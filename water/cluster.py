"""Start the demo federation, crash one site, check the result.

  python -m water.cluster                      # 3 hospitals + cloud, hospital-a killed mid-run
  python -m water.cluster --no-crash           # nobody crashes
  python -m water.cluster --logs runs/latest   # keep each site's log and a summary.json
  python -m water.cluster --docker             # each site in its own container, real link delays

By default each site is its own ``python -m water.peer`` process with its own HTTP port. With
``--docker`` each site is its own container (``compose.yaml``), with its own address on a private
network, delaying its packets to each peer by the demo's round trip (``water/links.py``). The
launcher only starts them, kills one with SIGKILL (no warning, no goodbye message, like a power
cut), reads ``/status`` from each at the end, and checks:

1. **separate processes** (or **separate containers**): every site has its own process id (or
   container) and port and answered ``/health``; in containers, every site also runs as an
   unprivileged user with no capabilities left;
2. **privacy**: no strict-local job was offered to, or run at, another site;
3. **nothing lost**: at every live hospital, every job it submitted either finished or went to
   human review, with nothing left in flight;
4. **crash detected**: every live site came to suspect the crashed one, after the crash;
5. **no false alarms**: no live site was ever suspected;
6. **no job ran twice**: no job was started at two live sites (a slow answer taken for a dead
   peer would do that: the job is retried while its first attempt still runs);
7. **no errors logged**: no site's log holds a Python traceback (a thread that died quietly,
   such as a sender that stopped sending, would otherwise go unnoticed);
8. **link delays** (containers only): the round trip each site measured to each live peer is
   the one ``water/links.py`` applied, give or take.

The exit code is 0 only if every check passes. Timing here is real (threads, sockets, the OS
scheduler), so the exact counts change from run to run; the checks are what must always hold.
The launcher itself takes no decision: it is the person pulling the plug, not a coordinator.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TextIO

from water.failure import DETECTORS
from water.federation import CLOUD, HOSPITALS, LIAR
from water.links import PROFILES
from water.node import ENV_OPTIONS
from water.peer import SERVERS
from water.trust import TRUST_MODELS

SITES = (*HOSPITALS, CLOUD)
RUNTIMES = ("processes", "docker")


def free_ports(n: int) -> list[int]:
    socks = []
    try:
        for _ in range(n):
            s = socket.socket()
            s.bind(("127.0.0.1", 0))
            socks.append(s)
        return [s.getsockname()[1] for s in socks]
    finally:
        for s in socks:
            s.close()


def get_json(url: str, timeout: float = 2.0) -> Any:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read())


@dataclass
class Check:
    name: str
    ok: bool
    detail: str


@dataclass
class RunResult:
    checks: list[Check]
    sites: dict[str, dict[str, Any]]
    ids: dict[str, str]  # process id, or container id
    urls: dict[str, str]
    crashed: str | None
    crash_tick: int | None
    events: list[dict[str, Any]] = field(default_factory=list)
    logs: str = ""
    runtime: str = "processes"

    @property
    def ok(self) -> bool:
        return all(c.ok for c in self.checks)

    def to_json(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "runtime": self.runtime,
            "checks": [c.__dict__ for c in self.checks],
            "ids": self.ids,
            "urls": self.urls,
            "crashed": self.crashed,
            "crash_tick": self.crash_tick,
            "sites": self.sites,
            "events": self.events,
            "logs": self.logs,
        }


class ProcessRuntime:
    """Each site a ``python -m water.peer`` process on 127.0.0.1."""

    kind = "processes"
    startup_s = 10.0

    def __init__(self, log_dir: Path, server: str) -> None:
        self.log_dir = log_dir
        self.server = server
        self.urls: dict[str, str] = {}
        self.procs: dict[str, subprocess.Popen[bytes]] = {}
        self.files: list[Any] = []

    def prepare(self) -> None:
        pass

    def start(self, epoch: float, settings: dict[str, str]) -> None:
        ports = dict(zip(SITES, free_ports(len(SITES)), strict=True))
        self.urls = {s: f"http://127.0.0.1:{p}" for s, p in ports.items()}
        for name in SITES:
            cmd = [sys.executable, "-m", "water.peer", "--name", name, "--port", str(ports[name])]
            for peer in SITES:
                if peer != name:
                    cmd += ["--peer", f"{peer}={self.urls[peer]}"]
            cmd += ["--epoch", repr(epoch), "--server", self.server]
            for opt, value in settings.items():
                cmd += [opt, value]
            out = open(self.log_dir / f"{name}.log", "wb")  # noqa: SIM115
            self.files.append(out)
            self.procs[name] = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT)

    def ids(self) -> dict[str, str]:
        return {n: str(p.pid) for n, p in self.procs.items()}

    def kill(self, site: str) -> str:
        self.procs[site].send_signal(signal.SIGKILL)
        self.procs[site].wait(timeout=5)
        return f"pid {self.procs[site].pid}"

    def stop(self) -> None:
        for p in self.procs.values():
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in self.procs.values():
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        for f in self.files:
            f.close()


# water.peer option -> the environment variable compose.yaml passes to every site
_ENV_FOR = {opt: var for var, opt in ENV_OPTIONS.items()}


class DockerRuntime:
    """Each site its own container (``compose.yaml``), on a private network, with link delays."""

    kind = "docker"
    startup_s = 30.0

    def __init__(
        self, log_dir: Path, server: str, compose_file: Path, net: str, links: str, project: str
    ) -> None:
        self.log_dir = log_dir
        self.server = server
        self.compose_file = compose_file
        self.net = net
        self.links = links
        self.project = project
        self.urls: dict[str, str] = {}
        self.env: dict[str, str] = {}

    def _compose(self, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        cmd = ["docker", "compose", "-p", self.project, "-f", str(self.compose_file), *args]
        r = subprocess.run(
            cmd, env={**os.environ, **self.env}, capture_output=True, text=True, check=False
        )
        if check and r.returncode != 0:
            raise RuntimeError(f"{' '.join(cmd)} failed:\n{r.stderr.strip()}")
        return r

    def prepare(self) -> None:
        self._compose("build")
        self._compose("down", "-v", "--remove-orphans", check=False)  # leftovers of a past run

    def start(self, epoch: float, settings: dict[str, str]) -> None:
        ports = dict(zip(SITES, free_ports(len(SITES)), strict=True))
        self.urls = {s: f"http://127.0.0.1:{p}" for s, p in ports.items()}
        self.env = {
            "WATER_EPOCH": repr(epoch),
            "WATER_NET": self.net,
            "WATER_LINKS": self.links,
            "WATER_SERVER": self.server,
            "WATER_LOG": "json",
            **{_ENV_FOR[opt]: value for opt, value in settings.items()},
            **{f"WATER_PORT_{s.upper().replace('-', '_')}": str(p) for s, p in ports.items()},
        }
        self._compose("up", "-d")

    def ids(self) -> dict[str, str]:
        out = self._compose("ps", "-a", "--format", "json").stdout.strip()
        rows = json.loads(out) if out.startswith("[") else [json.loads(x) for x in out.splitlines()]
        return {r["Service"]: r["ID"][:12] for r in rows if r.get("Service") in SITES}

    def kill(self, site: str) -> str:
        cid = self.ids().get(site, "?")
        self._compose("kill", "-s", "KILL", site)
        return f"container {cid}"

    def stop(self) -> None:
        for name in SITES:
            r = self._compose("logs", "--no-color", "--no-log-prefix", name, check=False)
            (self.log_dir / f"{name}.log").write_text(r.stdout)
        self._compose("down", "-v", "--remove-orphans", "-t", "5", check=False)


def find_compose_file() -> Path:
    # the repository's own file first (an editable install), then the current directory
    for candidate in (
        Path(__file__).resolve().parents[1] / "compose.yaml",
        Path.cwd() / "compose.yaml",
    ):
        if candidate.exists():
            return candidate
    raise FileNotFoundError("compose.yaml not found: run from a clone of the repository")


def run_cluster(
    *,
    tick_s: float = 0.1,
    seed: int = 1,
    ticks: int = 60,
    rate: float = 0.8,
    warmup: int = 15,
    drain: int = 25,
    crash: str | None = "hospital-a",
    crash_at: int = 30,
    trust_model: str = "sonnek",
    detector: str = "phi",
    logs: Path | None = None,
    echo: TextIO | None = None,
    server: str = "auto",
    runtime: str = "processes",
    links: str = "demo",
    net: str = "10.77.1",
    compose_file: Path | None = None,
    hop_s: float = 0.3,
) -> RunResult:
    """Run the federation; ``crash_at`` counts from the workload start."""
    if crash is not None and crash not in SITES:
        raise ValueError(f"unknown site {crash!r}")
    if crash is not None and detector == "none":
        raise ValueError("a crash run needs a failure detector (fixed or phi)")
    log_dir = logs or Path(tempfile.mkdtemp(prefix="water-run-"))
    log_dir.mkdir(parents=True, exist_ok=True)

    def say(line: str) -> None:
        if echo:
            print(line, file=echo, flush=True)

    rt: ProcessRuntime | DockerRuntime
    if runtime == "processes":
        rt = ProcessRuntime(log_dir, server)
    elif runtime == "docker":
        rt = DockerRuntime(
            log_dir,
            "fastapi" if server == "auto" else server,
            compose_file or find_compose_file(),
            net,
            links,
            project=f"water-cluster-{os.getpid()}",
        )
        say("building the site image (docker compose build)...")
    else:
        raise ValueError(f"unknown runtime {runtime!r}; choose from {RUNTIMES}")
    rt.prepare()

    stop_tick = warmup + ticks + drain
    settings = {
        "--tick": str(tick_s), "--seed": str(seed), "--ticks": str(ticks), "--rate": str(rate),
        "--start": str(warmup), "--trust-model": trust_model, "--detector": detector,
        "--stop-after": str(stop_tick + 50), "--hop": str(hop_s),
    }  # fmt: skip
    # containers take a few seconds to start: agree a start time that far ahead
    epoch = time.time() + (4.0 if rt.kind == "docker" else 0.0)

    def tick_now() -> int:
        return int((time.time() - epoch) // tick_s)

    def wait_for_tick(t: int) -> None:
        delay = epoch + t * tick_s - time.time()
        if delay > 0:
            time.sleep(delay)

    healthy: dict[str, bool] = {}
    ids: dict[str, str] = {}
    crash_tick: int | None = None
    statuses: dict[str, dict[str, Any]] = {}
    try:
        rt.start(epoch, settings)
        deadline = time.time() + rt.startup_s
        for name in SITES:
            while time.time() < deadline:
                try:
                    healthy[name] = bool(get_json(rt.urls[name] + "/health", 0.5).get("ok"))
                    break
                except OSError:
                    time.sleep(0.05)
            healthy.setdefault(name, False)
        ids = rt.ids()
        for name in SITES:
            say(f"  {name:<11} {'pid' if rt.kind == 'processes' else 'container'} "
                f"{ids.get(name, '?'):<13} {rt.urls[name]}")  # fmt: skip
        if tick_now() >= warmup:
            say(
                f"warning: sites took until tick {tick_now()} to start (workload began at {warmup})"
            )

        last_seen: dict[str, Any] = {}
        if crash is not None:
            crash_tick = warmup + crash_at
            wait_for_tick(crash_tick)
            try:
                last_seen = get_json(rt.urls[crash] + "/status")
            except OSError:
                last_seen = {}
            what = rt.kill(crash)
            say(f"tick {crash_tick}: killed {crash} ({what}) with SIGKILL")

        wait_for_tick(stop_tick + 1)
        for name in SITES:
            if name == crash:
                statuses[name] = {**last_seen, "crashed_at_tick": crash_tick}
                continue
            try:
                statuses[name] = get_json(rt.urls[name] + "/status")
            except OSError as e:
                statuses[name] = {"error": f"no answer: {e}"}
    finally:
        rt.stop()

    events: list[dict[str, Any]] = []
    errors: dict[str, int] = {}
    for name in SITES:
        path = log_dir / f"{name}.log"
        lines = path.read_text().splitlines() if path.exists() else []
        errors[name] = sum(1 for line in lines if line.startswith("Traceback"))
        for line in lines:
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(rec, dict) and "event" in rec:
                events.append(rec)
    events.sort(key=lambda r: (r["tick"], r["site"]))

    checks = _checks(statuses, ids, rt.urls, healthy, crash, crash_tick, rt.kind, errors)
    result = RunResult(
        checks, statuses, ids, rt.urls, crash, crash_tick, events, str(log_dir), rt.kind
    )
    (log_dir / "summary.json").write_text(json.dumps(result.to_json(), indent=2))
    return result


def _checks(
    st: dict[str, dict[str, Any]],
    ids: dict[str, str],
    urls: dict[str, str],
    healthy: dict[str, bool],
    crash: str | None,
    crash_tick: int | None,
    runtime: str = "processes",
    errors: dict[str, int] | None = None,
) -> list[Check]:
    live = [s for s in SITES if s != crash]
    checks: list[Check] = []

    distinct_ids = set(ids.values())
    ports = {u.rsplit(":", 1)[1] for u in urls.values()}
    if runtime == "docker":
        rts = {n: st.get(n, {}).get("runtime", {}) for n in SITES}
        hosts = {r.get("hostname") for r in rts.values()} - {None}
        unprivileged = [
            n
            for n, r in rts.items()
            if r.get("uid") not in (None, 0) and r.get("capabilities") == "0"
        ]
        checks.append(
            Check(
                "separate containers",
                len(distinct_ids) == len(SITES) and len(hosts) == len(SITES)
                and len(ports) == len(SITES) and all(healthy.values())
                and len(unprivileged) == len(SITES),
                f"{len(distinct_ids)} containers, {len(hosts)} hostnames, {len(ports)} ports, "
                f"{sum(healthy.values())} answered /health, {len(unprivileged)} running as a "
                "non-root user with no capabilities",
            )
        )  # fmt: skip
    else:
        checks.append(
            Check(
                "separate processes",
                len(distinct_ids) == len(SITES) and len(ports) == len(SITES)
                and all(healthy.values()) and str(os.getpid()) not in distinct_ids,
                f"{len(distinct_ids)} processes, {len(ports)} ports, "
                f"{sum(healthy.values())} answered /health",
            )
        )  # fmt: skip

    leaked_runs = sum(
        s.get("hosted_for_peers_by_privacy", {}).get("strict-local", 0) for s in st.values()
    )
    leaked_mb = sum(
        s.get("transport", {}).get("data_mb_sent_between_sites", {}).get("strict-local", 0)
        for s in st.values()
    )  # fmt: skip
    moved: dict[str, float] = {}
    for s in st.values():
        for k, v in s.get("transport", {}).get("data_mb_sent_between_sites", {}).items():
            moved[k] = moved.get(k, 0) + v
    checks.append(
        Check(
            "privacy",
            leaked_runs == 0 and leaked_mb == 0,
            f"strict-local jobs run at another site: {leaked_runs}; strict-local MB offered to "
            f"another site: {leaked_mb}; MB offered by label: {dict(sorted(moved.items()))}",
        )
    )

    parts, lost_ok = [], True
    for h in HOSPITALS:
        if h == crash:
            continue
        s = st.get(h, {})
        stats = s.get("stats", {})
        sub, done, rev = (
            stats.get("submitted", -1),
            stats.get("completed", 0),
            stats.get("review", 0),
        )
        left = s.get("unfinished", -1) + s.get("jobs_not_yet_submitted", -1)
        ok = sub == done + rev and left == 0 and sub == s.get("jobs_scheduled", -2)
        lost_ok &= ok
        parts.append(f"{h}: {sub} = {done} done + {rev} review, {left} left")
    checks.append(Check("nothing lost", lost_ok, "; ".join(parts)))

    if crash is not None and crash_tick is not None:
        delays, missed = [], []
        for name in live:
            hits = [t for t, p in st.get(name, {}).get("suspicion_log", []) if p == crash]
            after = [t for t in hits if t >= crash_tick]
            if after:
                delays.append(after[0] - crash_tick)
            else:
                missed.append(name)
        checks.append(
            Check(
                "crash detected",
                not missed,
                (
                    f"all {len(live)} live sites suspected {crash}, "
                    f"{min(delays)} to {max(delays)} ticks after the crash"
                )
                if not missed
                else f"never suspected by {missed}",
            )
        )

    false = []
    for name in live:
        for t, peer in st.get(name, {}).get("suspicion_log", []):
            if peer != crash or (crash_tick is not None and t < crash_tick):
                false.append(f"{name} suspected {peer} at tick {t}")
    checks.append(
        Check("no false alarms", not false, "none" if not false else "; ".join(false[:5]))
    )
    started = Counter(j for name in live for j in st.get(name, {}).get("started_here", []))
    twice = sorted(j for j, n in started.items() if n > 1)
    late = sum(st.get(name, {}).get("stats", {}).get("late_answers", 0) for name in live)
    checks.append(
        Check(
            "no job ran twice",
            not twice,
            f"{len(started)} jobs started at live sites, none twice; late answers: {late}"
            if not twice
            else f"started twice: {', '.join(twice[:5])}; late answers: {late}",
        )
    )
    logged = {name: n for name, n in (errors or {}).items() if n}
    checks.append(
        Check(
            "no errors logged",
            not logged,
            "no traceback in any site's log"
            if not logged
            else "; ".join(f"{name}: {n} traceback(s)" for name, n in sorted(logged.items())),
        )
    )
    if runtime == "docker":
        checks.append(_link_check(st, live))
    return checks


def _link_check(st: dict[str, dict[str, Any]], live: list[str]) -> Check:
    """Each live site's measured round trip to each live peer against the delay it applied
    plus the delay the peer applied back (equal here: both halves of the demo's round trip)."""
    worst, bad, n = 0.0, [], 0
    for name in live:
        applied = {
            link["peer"]: link["rtt_ms"]
            for link in (st.get(name, {}).get("link_delays") or {}).get("links", [])
        }
        measured = st.get(name, {}).get("measured_rtt_ms", {})
        for peer in live:
            if peer == name:
                continue
            want, got = applied.get(peer), (measured.get(peer) or {}).get("median_ms")
            if want is None or got is None:
                bad.append(f"{name}->{peer}: no {'delay applied' if want is None else 'sample'}")
                continue
            n += 1
            worst = max(worst, abs(got - want) / want)
            if not 0.85 * want <= got <= 1.3 * want + 10:
                bad.append(f"{name}->{peer}: {got} ms measured, {want} ms applied")
    return Check(
        "link delays",
        not bad and n > 0,
        f"{n} links measured, each within {worst:.0%} of the round trip applied"
        if not bad and n
        else "; ".join(bad[:5]) or "nothing measured",
    )


def render(r: RunResult) -> str:
    out = [
        "",
        (
            "| site | submitted | done | review | sent to peers | hosted for peers "
            "| failed claims | timed out | messages sent / lost | trust in liar |"
        ),
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for name in SITES:
        s = r.sites.get(name, {})
        stats = s.get("stats", {})
        tr = s.get("transport", {})
        sent, lost = sum(tr.get("sent", {}).values()), sum(tr.get("lost", {}).values())
        liar = s.get("trust", {}).get(LIAR, "-")
        label = f"{name} (killed)" if name == r.crashed else name
        out.append(
            f"| {label} | {stats.get('submitted', '-')} | {stats.get('completed', '-')} "
            f"| {stats.get('review', '-')} | {stats.get('sent_to_peers', '-')} "
            f"| {stats.get('hosted_for_peers', '-')} | {stats.get('failed_claims', '-')} "
            f"| {stats.get('timed_out', '-')} | {sent} / {lost} | {liar} |"
        )
    if r.crashed:
        out.append(f"\n{r.crashed}'s row is its last /status before it was killed.")
    if r.runtime == "docker":
        out.append(
            "\nRound trips each site measured (TCP connect, median ms; applied in brackets):"
        )
        for name in SITES:
            s = r.sites.get(name, {})
            applied = {
                link["peer"]: link["rtt_ms"]
                for link in (s.get("link_delays") or {}).get("links", [])
            }
            cells = [
                f"{peer} {m.get('median_ms')} ({applied.get(peer, '-')})"
                for peer, m in sorted(s.get("measured_rtt_ms", {}).items())
            ]
            out.append(f"  {name:<11} " + ", ".join(cells))
    out.append("\nKey events (from each site's own log):")
    keys = ("suspects", "stops sending", "hears from", "held")
    for e in r.events:
        if any(k in e["event"] for k in keys):
            out.append(f"  {e['event']}")
    out.append("\nChecks:")
    for c in r.checks:
        out.append(f"  {'PASS' if c.ok else 'FAIL'}  {c.name}: {c.detail}")
    out.append(f"\nLogs and summary.json: {r.logs}")
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Run the WATER demo federation as real processes")
    ap.add_argument("--tick", type=float, default=0.1, help="seconds per tick")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--ticks", type=int, default=60, help="ticks of workload")
    ap.add_argument("--rate", type=float, default=0.8)
    ap.add_argument("--crash", default="hospital-a", choices=SITES)
    ap.add_argument("--crash-at", type=int, default=30, help="ticks after the workload starts")
    ap.add_argument("--no-crash", action="store_true")
    ap.add_argument("--trust-model", default="sonnek", choices=TRUST_MODELS)
    ap.add_argument("--detector", default="phi", choices=[d for d in DETECTORS if d != "none"])
    ap.add_argument("--logs", type=Path, default=None, help="directory for logs and summary.json")
    ap.add_argument("--json", action="store_true", help="print summary.json instead of tables")
    ap.add_argument("--server", default="auto", choices=SERVERS, help="HTTP server for each site")
    ap.add_argument(
        "--docker", action="store_true", help="each site in its own container (compose.yaml)"
    )
    ap.add_argument("--links", default="demo", choices=PROFILES, help="link delays (--docker)")
    ap.add_argument("--net", default="10.77.1", help="first three octets of the private network")
    ap.add_argument(
        "--hop", type=float, default=0.3, help="longest one-way message time (s), for timeouts"
    )
    a = ap.parse_args(argv)
    crash = None if a.no_crash else a.crash
    where = (
        f"containers on {a.net}.0/24, link delays: {a.links}"
        if a.docker
        else "processes, HTTP on 127.0.0.1"
    )
    if not a.json:
        print(
            f"WATER: {len(SITES)} sites as separate {where}, "
            f"{a.tick} s per tick; workload seed {a.seed}, {a.ticks} ticks"
            + (f"; {crash} will be killed {a.crash_at} ticks in" if crash else "; no crash")
        )
    r = run_cluster(
        tick_s=a.tick,
        seed=a.seed,
        ticks=a.ticks,
        rate=a.rate,
        crash=crash,
        crash_at=a.crash_at,
        trust_model=a.trust_model,
        detector=a.detector,
        logs=a.logs,
        echo=None if a.json else sys.stdout,
        server=a.server,
        runtime="docker" if a.docker else "processes",
        links=a.links,
        net=a.net,
        hop_s=a.hop,
    )
    print(json.dumps(r.to_json(), indent=2) if a.json else render(r))
    return 0 if r.ok else 1


if __name__ == "__main__":
    sys.exit(main())
