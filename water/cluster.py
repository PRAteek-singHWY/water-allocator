"""Start the demo federation as separate processes on this machine, crash one, check the result.

  python -m water.cluster                      # 3 hospitals + cloud, hospital-a killed mid-run
  python -m water.cluster --no-crash           # nobody crashes
  python -m water.cluster --logs runs/latest   # keep each site's log and a summary.json

Each site is its own ``python -m water.peer`` process with its own HTTP port. The launcher only
starts them, kills one with SIGKILL (no warning, no goodbye message, like a power cut), reads
``/status`` from each at the end, and checks:

1. **separate processes**: every site has its own process id and port and answered ``/health``;
2. **privacy**: no strict-local job was offered to, or run at, another site;
3. **nothing lost**: at every live hospital, every job it submitted either finished or went to
   human review, with nothing left in flight;
4. **crash detected**: every live site came to suspect the crashed one, after the crash;
5. **no false alarms**: no live site was ever suspected.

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
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TextIO

from water.failure import DETECTORS
from water.federation import CLOUD, HOSPITALS, LIAR
from water.trust import TRUST_MODELS

SITES = (*HOSPITALS, CLOUD)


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
    pids: dict[str, int]
    urls: dict[str, str]
    crashed: str | None
    crash_tick: int | None
    events: list[dict[str, Any]] = field(default_factory=list)
    logs: str = ""

    @property
    def ok(self) -> bool:
        return all(c.ok for c in self.checks)

    def to_json(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "checks": [c.__dict__ for c in self.checks],
            "pids": self.pids,
            "urls": self.urls,
            "crashed": self.crashed,
            "crash_tick": self.crash_tick,
            "sites": self.sites,
            "events": self.events,
            "logs": self.logs,
        }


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
) -> RunResult:
    """Run the federation as separate processes; ``crash_at`` counts from the workload start."""
    if crash is not None and crash not in SITES:
        raise ValueError(f"unknown site {crash!r}")
    if crash is not None and detector == "none":
        raise ValueError("a crash run needs a failure detector (fixed or phi)")
    log_dir = logs or Path(tempfile.mkdtemp(prefix="water-run-"))
    log_dir.mkdir(parents=True, exist_ok=True)

    def say(line: str) -> None:
        if echo:
            print(line, file=echo, flush=True)

    ports = dict(zip(SITES, free_ports(len(SITES)), strict=True))
    urls = {s: f"http://127.0.0.1:{p}" for s, p in ports.items()}
    epoch = time.time()
    stop_tick = warmup + ticks + drain
    procs: dict[str, subprocess.Popen[bytes]] = {}
    files: list[Any] = []

    def tick_now() -> int:
        return int((time.time() - epoch) // tick_s)

    def wait_for_tick(t: int) -> None:
        delay = epoch + t * tick_s - time.time()
        if delay > 0:
            time.sleep(delay)

    try:
        for name in SITES:
            cmd = [sys.executable, "-m", "water.peer", "--name", name, "--port", str(ports[name])]
            for peer in SITES:
                if peer != name:
                    cmd += ["--peer", f"{peer}={urls[peer]}"]
            cmd += [
                "--epoch", repr(epoch), "--tick", str(tick_s), "--seed", str(seed),
                "--ticks", str(ticks), "--rate", str(rate), "--start", str(warmup),
                "--trust-model", trust_model, "--detector", detector,
                "--stop-after", str(stop_tick + 50),
            ]  # fmt: skip
            out = open(log_dir / f"{name}.log", "wb")  # noqa: SIM115
            files.append(out)
            procs[name] = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT)

        healthy: dict[str, bool] = {}
        deadline = time.time() + 10.0
        for name in SITES:
            while time.time() < deadline:
                try:
                    healthy[name] = bool(get_json(urls[name] + "/health", 0.5).get("ok"))
                    break
                except OSError:
                    time.sleep(0.05)
            healthy.setdefault(name, False)
            say(f"  {name:<11} pid {procs[name].pid:<7} {urls[name]}")
        if tick_now() >= warmup:
            say(
                f"warning: sites took until tick {tick_now()} to start (workload began at {warmup})"
            )

        crash_tick: int | None = None
        last_seen: dict[str, Any] = {}
        if crash is not None:
            crash_tick = warmup + crash_at
            wait_for_tick(crash_tick)
            try:
                last_seen = get_json(urls[crash] + "/status")
            except OSError:
                last_seen = {}
            procs[crash].send_signal(signal.SIGKILL)
            procs[crash].wait(timeout=5)
            say(f"tick {crash_tick}: killed {crash} (pid {procs[crash].pid}) with SIGKILL")

        wait_for_tick(stop_tick + 1)
        statuses: dict[str, dict[str, Any]] = {}
        for name in SITES:
            if name == crash:
                statuses[name] = {**last_seen, "crashed_at_tick": crash_tick}
                continue
            try:
                statuses[name] = get_json(urls[name] + "/status")
            except OSError as e:
                statuses[name] = {"error": f"no answer: {e}"}
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in procs.values():
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        for f in files:
            f.close()

    events: list[dict[str, Any]] = []
    for name in SITES:
        for line in (log_dir / f"{name}.log").read_text().splitlines():
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(rec, dict) and "event" in rec:
                events.append(rec)
    events.sort(key=lambda r: (r["tick"], r["site"]))

    checks = _checks(statuses, procs, ports, healthy, crash, crash_tick)
    result = RunResult(
        checks,
        statuses,
        {n: p.pid for n, p in procs.items()},
        urls,
        crash,
        crash_tick,
        events,
        str(log_dir),
    )
    (log_dir / "summary.json").write_text(json.dumps(result.to_json(), indent=2))
    return result


def _checks(
    st: dict[str, dict[str, Any]],
    procs: dict[str, subprocess.Popen[bytes]],
    ports: dict[str, int],
    healthy: dict[str, bool],
    crash: str | None,
    crash_tick: int | None,
) -> list[Check]:
    live = [s for s in SITES if s != crash]
    checks: list[Check] = []

    pids = {p.pid for p in procs.values()}
    checks.append(
        Check(
            "separate processes",
            len(pids) == len(SITES) and len(set(ports.values())) == len(SITES)
            and all(healthy.values()) and os.getpid() not in pids,
            f"{len(pids)} processes, {len(set(ports.values()))} ports, "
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
    return checks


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
    a = ap.parse_args(argv)
    crash = None if a.no_crash else a.crash
    if not a.json:
        print(
            f"WATER: {len(SITES)} sites as separate processes, HTTP on 127.0.0.1, "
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
    )
    print(json.dumps(r.to_json(), indent=2) if a.json else render(r))
    return 0 if r.ok else 1


if __name__ == "__main__":
    sys.exit(main())
