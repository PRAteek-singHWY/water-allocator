"""One site as its own operating-system process, talking real HTTP to the other sites.

This is the same ``Site`` as in ``water/federation.py`` (same allocator, trust model, failure
detector, privacy checks); only the clock and the wire are real here:

- **No shared clock object.** Each process reads its own system clock. A tick is
  ``floor((time.time() - epoch) / tick_s)``, where ``epoch`` is an agreed start time passed on
  the command line. On one machine (or containers on one host) all processes read the same
  kernel clock; across machines this assumes clocks synchronised by NTP, as real sites would be.
- **No shared memory.** The only path between sites is an HTTP request carrying a JSON
  envelope (``water/wire.py``). A crashed peer is a refused connection or a timeout, nothing
  more: the site learns about it the way a real one would, from silence.
- **One thread owns the site.** HTTP handler threads only put decoded messages on a queue; the
  main loop drains it at each tick, so the ``Site`` logic never runs concurrently.

HTTP endpoints of a site:

  GET  /health     {"site": ..., "ok": true}
  GET  /status     what this site knows and has done so far (JSON)
  POST /messages   a list of envelopes from a peer (the federation protocol)
  POST /submit     {"workflow": "...", "privacy": "..." | null}: an operator submits a job
  GET  /docs       interactive API documentation (FastAPI server only)

There is no authentication yet: the sender's name in an envelope is believed if it is a known
peer. Signing envelopes (or mutual TLS) is the obvious next step before this leaves a test bed.

Run one site:
  python -m water.peer --name hospital-a --port 8701 \
      --peer hospital-b=http://127.0.0.1:8702 --peer clinic-c=http://127.0.0.1:8703 \
      --peer cloud=http://127.0.0.1:8704 --epoch 1765200000
Or start all four at once with ``python -m water.cluster``.
"""

from __future__ import annotations

import argparse
import http.client
import json
import math
import os
import platform
import queue
import random
import signal
import socket
import statistics
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import FrameType
from typing import Any, Protocol

from water.failure import DETECTORS, make_detector
from water.federation import (
    HOSPITALS,
    STARTED,
    Job,
    Message,
    Offer,
    Site,
    demo_nodes,
    demo_workload,
)
from water.intents import WorkflowIntent
from water.policy import get_policy
from water.trust import TRUST_MODELS, make_trust
from water.wire import WireError, envelope, open_envelope
from water.workflows import CATALOG

MAX_BODY = 1 << 20  # 1 MiB per request is far more than a batch of messages needs


class HttpTransport:
    """Sends a site's messages to its peers over HTTP, one sender thread per peer.

    ``send`` never blocks the site: it queues the envelope. Each peer's thread posts whatever
    has queued up as one JSON list, in order. If the peer cannot be reached (refused, timed
    out, error status, a reply cut short) the batch is dropped and counted as lost, exactly like
    a message to a crashed site in the simulator. The site's own offer timeout then retries the
    job. A sender thread never stops on an error: one bad reply must not cut a link for good.
    """

    def __init__(self, me: str, peers: dict[str, str], *, timeout_s: float = 0.5) -> None:
        self.me = me
        self.peers = dict(peers)
        self.timeout_s = timeout_s
        self.sent: dict[str, int] = {}
        self.lost: dict[str, int] = {}
        self.data_mb_moved: dict[str, float] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._queues: dict[str, queue.Queue[dict[str, Any]]] = {p: queue.Queue() for p in peers}
        self._threads = [
            threading.Thread(target=self._pump, args=(p,), name=f"send-{p}", daemon=True)
            for p in peers
        ]
        for t in self._threads:
            t.start()

    def send(self, src: str, dst: str, msg: Message, now: int) -> None:
        if src != self.me:
            raise ValueError(f"this transport sends for {self.me}, not {src}")
        if dst not in self.peers:
            raise ValueError(f"{dst} is not a peer of {self.me}")
        kind = type(msg).__name__
        with self._lock:
            self.sent[kind] = self.sent.get(kind, 0) + 1
            if isinstance(msg, Offer):
                label = msg.job.intent.privacy or "unlabelled"
                self.data_mb_moved[label] = (
                    self.data_mb_moved.get(label, 0.0) + msg.job.intent.data_size_mb
                )
        self._queues[dst].put(envelope(src, dst, msg, now))

    def _pump(self, peer: str) -> None:
        q, url = self._queues[peer], self.peers[peer].rstrip("/") + "/messages"
        while not self._stop.is_set():
            try:
                batch = [q.get(timeout=0.1)]
            except queue.Empty:
                continue
            while True:
                try:
                    batch.append(q.get_nowait())
                except queue.Empty:
                    break
            body = json.dumps(batch).encode()
            req = urllib.request.Request(
                url, data=body, method="POST", headers={"Content-Type": "application/json"}
            )
            try:
                with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                    resp.read()
            except (OSError, http.client.HTTPException, ValueError):
                # refused, timed out, an error status (URLError and TimeoutError are OSErrors),
                # or a reply cut short or malformed (HTTPException): drop the batch, keep going
                with self._lock:
                    for env in batch:
                        kind = str(env["msg"]["kind"])
                        self.lost[kind] = self.lost.get(kind, 0) + 1

    def counters(self) -> dict[str, Any]:
        with self._lock:
            return {
                "sent": dict(sorted(self.sent.items())),
                "lost": dict(sorted(self.lost.items())),
                "queued": sum(q.qsize() for q in self._queues.values()),
                "data_mb_sent_between_sites": {
                    k: round(v) for k, v in sorted(self.data_mb_moved.items())
                },
            }

    def close(self) -> None:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=1.0)


@dataclass(frozen=True)
class PeerConfig:
    name: str
    port: int
    peers: dict[str, str]
    epoch: float
    host: str = "127.0.0.1"
    tick_s: float = 0.1
    trust_model: str = "sonnek"
    half_life: float = 60.0
    detector: str = "phi"
    tau: float = 0.6
    # the demo workload: this site submits its own share of it, from tick ``start`` on
    seed: int | None = 1
    ticks: int = 60
    rate: float = 0.8
    start: int = 10
    stop_after: int | None = None  # exit on our own at this tick (no orphans if a launcher dies)
    echo: bool = True  # print the event log (JSON lines) to stdout
    server: str = "auto"  # fastapi | stdlib | auto (fastapi when installed)
    log: str = "json"  # json: one JSON object per line; text: one readable line per event
    probe_every_s: float = 1.0  # how often to measure the round trip to each peer
    # the longest a message may take one way, HTTP batching included; an offer gets one hop
    # there and one back on top of the job's own duration before it is retried elsewhere
    hop_s: float = 0.3


@dataclass
class _Inbox:
    q: queue.Queue[tuple[str, Message] | Job] = field(default_factory=queue.Queue)
    accepted: int = 0
    rejected: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)


class SiteEndpoints:
    """What every HTTP front end of a site does, whatever the web framework.

    Both servers (``StdlibFrontend`` here, ``water.api.FastAPIFrontend``) only parse the request
    and call these methods, so they behave the same: same checks, same codes, same bodies.
    """

    def __init__(
        self,
        name: str,
        peers: frozenset[str],
        inbox: _Inbox,
        status: Callable[[], dict[str, Any]],
        new_job: Callable[[dict[str, Any]], Job],
    ) -> None:
        self.name = name
        self.peers = peers
        self.inbox = inbox
        self._status = status
        self._new_job = new_job

    def health(self) -> tuple[int, dict[str, Any]]:
        return 200, {"site": self.name, "ok": True}

    def status(self) -> tuple[int, dict[str, Any]]:
        return 200, self._status()

    def messages(self, body: Any) -> tuple[int, dict[str, Any]]:
        if not isinstance(body, list):
            return 400, {"error": "expected a list of envelopes"}
        ok, errors = 0, []
        for raw in body:
            try:
                self.inbox.q.put(open_envelope(raw, self.name, self.peers))
                ok += 1
            except WireError as e:
                errors.append(str(e))
        with self.inbox.lock:
            self.inbox.accepted += ok
            self.inbox.rejected += len(errors)
        return (202 if not errors else 400), {"accepted": ok, "rejected": errors}

    def submit(self, body: Any) -> tuple[int, dict[str, Any]]:
        try:
            job = self._new_job(body)
        except (WireError, ValueError) as e:
            return 400, {"error": str(e)}
        self.inbox.q.put(job)
        return 202, {"job_id": job.job_id}


class StdlibFrontend:
    """The site's HTTP API on Python's own ``http.server``: no dependencies, used for tests."""

    kind = "stdlib"

    def __init__(self, ep: SiteEndpoints, host: str, port: int) -> None:
        class Handler(BaseHTTPRequestHandler):
            server_version = "water-peer/0.1"

            def log_message(self, format: str, *args: Any) -> None:
                pass  # the site's own event log is the record; per-request lines are noise

            def _json(self, result: tuple[int, Any]) -> None:
                code, body = result
                data = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self) -> None:
                if self.path == "/health":
                    self._json(ep.health())
                elif self.path == "/status":
                    self._json(ep.status())
                else:
                    self._json((404, {"error": "not found"}))

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                if length <= 0 or length > MAX_BODY:
                    self._json((400, {"error": "missing or oversized body"}))
                    return
                try:
                    body = json.loads(self.rfile.read(length))
                except ValueError as e:
                    self._json((400, {"error": f"not JSON: {e}"}))
                    return
                if self.path == "/messages":
                    self._json(ep.messages(body))
                elif self.path == "/submit":
                    self._json(ep.submit(body))
                else:
                    self._json((404, {"error": "not found"}))

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._server.daemon_threads = True
        self.port: int = self._server.server_port
        self._thread = threading.Thread(target=self._server.serve_forever, name="http", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        if self._thread.is_alive():  # shutdown() waits for serve_forever, so only if it runs
            self._server.shutdown()
        self._server.server_close()


class Frontend(Protocol):
    kind: str
    port: int

    def start(self) -> None: ...

    def stop(self) -> None: ...


SERVERS = ("auto", "fastapi", "stdlib")


def fastapi_available() -> bool:
    try:
        import fastapi  # noqa: F401
        import uvicorn  # noqa: F401
    except ImportError:
        return False
    return True


def make_frontend(kind: str, ep: SiteEndpoints, host: str, port: int) -> Frontend:
    """``fastapi`` (the API Healthy lists for WATER), ``stdlib`` (no dependencies), or ``auto``:
    FastAPI when it is installed (``pip install -e ".[api]"``), otherwise the standard library."""
    if kind == "auto":
        kind = "fastapi" if fastapi_available() else "stdlib"
    if kind == "fastapi":
        from water.api import FastAPIFrontend

        return FastAPIFrontend(ep, host, port)
    if kind == "stdlib":
        return StdlibFrontend(ep, host, port)
    raise ValueError(f"unknown server {kind!r}; choose from {SERVERS}")


class LinkProbe:
    """Measures the real network round trip to each peer: the time a TCP connection takes to
    open (one SYN and its SYN-ACK), about once a second, with the address resolved beforehand so
    name lookup is not counted. On one machine this is a fraction of a millisecond; between
    containers with delays applied (``water/links.py``) it shows those delays are real."""

    def __init__(
        self, peers: dict[str, str], *, every_s: float = 1.0, timeout_s: float = 1.0, keep: int = 20
    ) -> None:
        self.targets: dict[str, tuple[str, int]] = {}
        for name, url in peers.items():
            parts = urllib.parse.urlsplit(url)
            self.targets[name] = (parts.hostname or "", parts.port or 80)
        self.every_s = every_s
        self.timeout_s = timeout_s
        self._samples: dict[str, deque[float]] = {p: deque(maxlen=keep) for p in peers}
        self._errors: dict[str, str] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="rtt-probe", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2.0)

    def measure(self, peer: str) -> float:
        host, port = self.targets[peer]
        family, kind, proto, _, addr = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)[0]
        with socket.socket(family, kind, proto) as sock:
            sock.settimeout(self.timeout_s)
            t0 = time.perf_counter()
            sock.connect(addr)
            return (time.perf_counter() - t0) * 1000.0

    def _loop(self) -> None:
        while not self._stop.wait(self.every_s):
            for peer in self.targets:
                try:
                    ms = self.measure(peer)
                except OSError as e:
                    with self._lock:
                        self._errors[peer] = type(e).__name__
                    continue
                with self._lock:
                    self._samples[peer].append(ms)
                    self._errors.pop(peer, None)

    def summary(self) -> dict[str, Any]:
        with self._lock:
            return {
                peer: {
                    "median_ms": round(statistics.median(s), 2) if s else None,
                    "samples": len(s),
                    "last_error": self._errors.get(peer),
                }
                for peer, s in sorted(self._samples.items())
            }


class PeerProcess:
    """Runs one ``Site`` against the real clock, with an HTTP server in front of it."""

    def __init__(self, cfg: PeerConfig) -> None:
        if cfg.name not in demo_nodes():
            raise ValueError(f"unknown site {cfg.name!r}; choose from {sorted(demo_nodes())}")
        self.cfg = cfg
        self.transport = HttpTransport(cfg.name, cfg.peers)
        longest = max(spec.duration for spec in CATALOG.values())
        self.site = Site(
            cfg.name,
            demo_nodes()[cfg.name],
            [cfg.name, *cfg.peers],
            self.transport,
            get_policy("weighted"),
            tau=cfg.tau,
            trust=make_trust(cfg.trust_model, half_life_s=cfg.half_life),
            detector=make_detector(cfg.detector),
            offer_timeout=self.offer_timeout(longest, cfg),
        )
        self.schedule: dict[int, list[Job]] = {}
        if cfg.seed is not None and cfg.name in HOSPITALS:
            for t, site, job in demo_workload(cfg.seed, cfg.ticks, cfg.rate):
                if site == cfg.name:
                    self.schedule.setdefault(cfg.start + t, []).append(job)
        self.scheduled = sum(len(v) for v in self.schedule.values())
        self.inbox = _Inbox()
        self._ops = 0
        self._snapshot: dict[str, Any] = {}
        self._snap_lock = threading.Lock()
        self._stop = threading.Event()
        self.now = self.tick_of(time.time())
        self.endpoints = SiteEndpoints(
            cfg.name, frozenset(cfg.peers), self.inbox, self.status, self._operator_job
        )
        self.frontend = make_frontend(cfg.server, self.endpoints, cfg.host, cfg.port)
        self.port = self.frontend.port
        self.probe = LinkProbe(cfg.peers, every_s=cfg.probe_every_s)
        self.links = json.loads(os.environ.get("WATER_LINKS_APPLIED", "null"))

    @staticmethod
    def offer_timeout(longest: int, cfg: PeerConfig) -> int:
        """Ticks before an unanswered offer is retried: the longest job, one hop each way and
        a 2-tick margin. Too short, and a slow peer is taken for a dead one: the job is retried
        while the first attempt still runs, and may run twice (``late_answers`` counts it)."""
        hop = max(1, math.ceil(cfg.hop_s / cfg.tick_s - 1e-9))
        return longest + 2 * hop + 2

    def tick_of(self, wall: float) -> int:
        return int((wall - self.cfg.epoch) // self.cfg.tick_s)

    def _operator_job(self, body: dict[str, Any]) -> Job:
        if not isinstance(body, dict):
            raise WireError("expected an object")
        wf = body.get("workflow")
        if not isinstance(wf, str) or wf not in CATALOG:
            raise WireError(f"workflow must be one of {sorted(CATALOG)}")
        spec = CATALOG[wf]
        privacy = body.get("privacy", spec.privacy)
        if privacy is not None and not isinstance(privacy, str):
            raise WireError("privacy: expected a string or null")
        with self._snap_lock:
            self._ops += 1
            n = self._ops
        job_id = f"{self.cfg.name}/{wf}/op{n:03d}"
        intent = WorkflowIntent(
            job_id, self.cfg.name, spec.compute, spec.data_size_mb, privacy, spec.latency
        )
        return Job(job_id, self.cfg.name, wf, intent, random.randrange(1 << 30), self.now)

    # ---- the loop -----------------------------------------------------------------------

    def _one_tick(self, t: int) -> None:
        self.now = t
        before = len(self.site.events)  # events from messages received count too, not only ticks
        while True:
            try:
                item = self.inbox.q.get_nowait()
            except queue.Empty:
                break
            if isinstance(item, Job):
                self.site.submit(item)
            else:
                src, msg = item
                self.site.receive(src, msg, t)
        for job in self.schedule.pop(t, []):
            self.site.submit(job)
        self.site.tick(t)
        for e in self.site.events[before:]:
            self._emit({"site": self.cfg.name, "tick": t, "event": e})
        snap = self._build_status(t)
        with self._snap_lock:
            self._snapshot = snap

    def run(self) -> None:
        self.frontend.start()
        self.probe.start()
        self._emit(
            {
                "site": self.cfg.name,
                "listening": f"http://{self.cfg.host}:{self.port}",
                "server": self.frontend.kind,
                "peers": self.cfg.peers,
                "tick_s": self.cfg.tick_s,
                "jobs_scheduled": self.scheduled,
            }
        )
        self._stop.wait(max(0.0, self.cfg.epoch - time.time()))  # the agreed start, not before
        last = max(0, self.tick_of(time.time()))
        self._one_tick(last)
        try:
            while not self._stop.is_set():
                now = self.tick_of(time.time())
                for t in range(last + 1, now + 1):  # catch up, one tick at a time, in order
                    self._one_tick(t)
                last = max(last, now)
                if self.cfg.stop_after is not None and last >= self.cfg.stop_after:
                    break
                next_wall = self.cfg.epoch + (last + 1) * self.cfg.tick_s
                self._stop.wait(max(0.0, next_wall - time.time()))
        finally:
            self.probe.stop()
            self.frontend.stop()
            self.transport.close()

    def stop(self, *_: Any) -> None:
        self._stop.set()

    def _emit(self, record: dict[str, Any]) -> None:
        if not self.cfg.echo:
            return
        if self.cfg.log == "json":
            print(json.dumps(record), flush=True)
        elif "event" in record:
            print(record["event"], flush=True)  # each event already starts with its tick
        elif "listening" in record:
            print(
                f"{record['site']} listening on {record['listening']} ({record['server']}), "
                f"{record['jobs_scheduled']} jobs to submit, peers: {', '.join(record['peers'])}",
                flush=True,
            )
        else:
            print(json.dumps(record), flush=True)

    # ---- what /status shows -------------------------------------------------------------

    def _build_status(self, t: int) -> dict[str, Any]:
        s, st = self.site, self.site.stats
        known = sorted(v.node_id for v in s.store.snapshot(float(t)))
        hosted: dict[str, int] = {}
        for r in s.runs:
            if r.origin != s.name:
                label = r.privacy or "unlabelled"
                hosted[label] = hosted.get(label, 0) + 1
        with self.inbox.lock:
            inbox = {"accepted": self.inbox.accepted, "rejected": self.inbox.rejected}
        return {
            "site": s.name,
            "tick": t,
            "jobs_scheduled": self.scheduled,
            "jobs_not_yet_submitted": sum(len(v) for v in self.schedule.values()),
            "stats": {
                "submitted": st.submitted,
                "ran_at_home": st.placed_local,
                "sent_to_peers": st.placed_remote,
                "hosted_for_peers": st.hosted_for_peers,
                "completed": st.completed,
                "failed_claims": st.failed,
                "busy": st.busy,
                "refused_by_peer": st.refused_by_peer,
                "refused_offers": st.refused_offers,
                "timed_out": st.timed_out,
                "offers_to_suspected": st.offers_to_suspected,
                "late_answers": st.late_answers,
                "review": sum(st.review.values()),
                "review_reasons": dict(sorted(st.review.items())),
            },
            "unfinished": len(s.in_flight) + len(s.queue),
            "offer_timeout_ticks": s.offer_timeout,
            "started_here": [r.job_id for r in s.runs if r.admission == STARTED],
            "hosted_for_peers_by_privacy": dict(sorted(hosted.items())),
            "sent_to": dict(sorted(s.sent_to.items())),
            "trust": ({n: round(s.trust.rating(n, float(t)), 3) for n in known} if s.trust else {}),
            "trust_model": s.trust.describe() if s.trust else None,
            "suspected": dict(sorted(s.suspected_since.items())),
            "suspicion_log": [list(x) for x in s.suspicion_log],
            "transport": self.transport.counters(),
            "inbox": inbox,
            "outputs": len(s.outputs),
            "events": s.events[-30:],
            "runtime": {
                "pid": os.getpid(),
                "hostname": socket.gethostname(),
                "server": self.frontend.kind,
                "python": platform.python_version(),
                "uid": os.getuid(),
                "capabilities": _effective_capabilities(),
            },
            "measured_rtt_ms": self.probe.summary(),
            "link_delays": self.links,
        }

    def status(self) -> dict[str, Any]:
        with self._snap_lock:
            return dict(self._snapshot)


def _parse_peer(text: str) -> tuple[str, str]:
    name, sep, url = text.partition("=")
    if not sep or not name or not url.startswith("http"):
        raise argparse.ArgumentTypeError("expected NAME=http://host:port")
    return name, url


def _effective_capabilities() -> str | None:
    """The process's effective Linux capabilities as a hex mask (``0`` = none); None elsewhere."""
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("CapEff:"):
                    return line.split()[1].lstrip("0") or "0"
    except OSError:
        pass
    return None


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Run one WATER site as its own process")
    ap.add_argument("--name", required=True, choices=sorted(demo_nodes()))
    ap.add_argument("--host", default="127.0.0.1", help="address to listen on")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--peer", action="append", type=_parse_peer, default=[], metavar="NAME=URL")
    ap.add_argument("--epoch", type=float, required=True, help="agreed start time (unix seconds)")
    ap.add_argument("--tick", type=float, default=0.1, help="seconds per tick")
    ap.add_argument("--trust-model", default="sonnek", choices=TRUST_MODELS)
    ap.add_argument("--detector", default="phi", choices=DETECTORS)
    ap.add_argument("--seed", type=int, default=1, help="demo workload seed (-1: no workload)")
    ap.add_argument("--ticks", type=int, default=60, help="ticks of demo workload")
    ap.add_argument("--rate", type=float, default=0.8)
    ap.add_argument("--start", type=int, default=10, help="tick the workload starts at")
    ap.add_argument("--stop-after", type=int, default=None, help="exit at this tick")
    ap.add_argument("--server", default="auto", choices=SERVERS, help="HTTP server to use")
    ap.add_argument("--log", default="json", choices=("json", "text"), help="event log format")
    ap.add_argument(
        "--hop", type=float, default=0.3, help="longest one-way message time (s), for timeouts"
    )
    return ap


def main(argv: list[str] | None = None) -> int:
    ap = build_parser()
    a = ap.parse_args(argv)
    peers = dict(a.peer)
    if a.name in peers:
        ap.error("a site is not its own peer")
    cfg = PeerConfig(
        name=a.name,
        port=a.port,
        peers=peers,
        epoch=a.epoch,
        host=a.host,
        tick_s=a.tick,
        trust_model=a.trust_model,
        detector=a.detector,
        seed=None if a.seed < 0 else a.seed,
        ticks=a.ticks,
        rate=a.rate,
        start=a.start,
        stop_after=a.stop_after,
        server=a.server,
        log=a.log,
        hop_s=a.hop,
    )
    proc = PeerProcess(cfg)

    def _graceful(signum: int, frame: FrameType | None) -> None:
        proc.stop()

    signal.signal(signal.SIGTERM, _graceful)
    signal.signal(signal.SIGINT, _graceful)
    proc.run()
    final = proc.status()
    if a.log == "json":
        print(json.dumps({"site": a.name, "final_status": final}), flush=True)
    else:
        st = final.get("stats", {})
        print(
            f"{a.name} stopped at tick {final.get('tick')}: submitted {st.get('submitted')}, "
            f"done {st.get('completed')}, review {st.get('review')}, hosted for peers "
            f"{st.get('hosted_for_peers')}; suspects {sorted(final.get('suspected', {})) or 'nobody'}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
