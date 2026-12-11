"""Decentralized execution: several sites, each deciding for itself, with no coordinator.

What the WATER idea asks for is a "demonstration of decentralized execution with sample
workflows". The single allocator in ``water.decision`` becomes one of several peers here:

- **Each site owns its nodes and is the only one that can start work on them.**
- **Each site runs its own allocator** over its own ``TelemetryStore`` and its own
  trust model (``water/trust.py``). There is no global view and no central scheduler.
- **Sites learn about each other only through messages** on a ``Network``:
  ``Telemetry`` (gossip of node reports, every few ticks, arriving late), ``Offer`` (please
  run this job on your node) and ``Result`` (what happened). A ``Site`` never holds a
  reference to another ``Site``; the network is the only path between them.
- **Privacy is enforced twice.** The origin's hard filter never offers a ``strict-local`` job
  to another site, and the receiving site refuses one if it ever arrives anyway.
- **Trust is local experience.** A site rates a node from the outcomes of the jobs *it* sent
  there. Whether sites should share those ratings is an open design question, so here they
  do not.

Outcomes a node can return, and what each means for trust:

- ``ok``: the job ran and finished. The node's claim held.
- ``failed``: the node accepted the job but did not really have the room, so the job died.
  The claim did not hold, and the origin lowers its rating of the node.
- ``busy``: an honest node declined because it had filled up since its last report. That's
  stale information, not a false claim, so trust is unchanged. The job is retried.
- ``refused``: the owner site turned the offer down on policy (for example strict-local).
  The job is retried.

Time is in ticks, delivered by ``Federation.step``, which plays the part of the clock and the
wire and nothing else. Everything is deterministic for a given seed. The same ``Site`` also runs
as its own operating-system process, talking real HTTP to the others (``water/peer.py``).
"""

from __future__ import annotations

import random
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any, Protocol

from water.decision import ReviewItem, allocate
from water.failure import FailureDetector, make_detector
from water.intents import WorkflowIntent
from water.policy import Policy, get_policy
from water.telemetry import NodeReport, TelemetryStore
from water.trust import TrustModel, make_trust
from water.workflows import CATALOG

OK, FAILED, BUSY, REFUSED, STARTED = "ok", "failed", "busy", "refused", "started"


@dataclass(frozen=True)
class Job:
    job_id: str
    origin: str
    workflow: str
    intent: WorkflowIntent
    seed: int
    submitted_at: int
    attempts: int = 0


@dataclass(frozen=True)
class Telemetry:
    report: NodeReport


@dataclass(frozen=True)
class Offer:
    job: Job
    node_id: str


@dataclass(frozen=True)
class Result:
    job_id: str
    node_id: str
    outcome: str
    output: dict[str, Any] = field(default_factory=dict)
    reason: str = ""
    attempt: int = 0  # which attempt of the job this answers (a job keeps its id across retries)


Message = Telemetry | Offer | Result


class Transport(Protocol):
    """How a site sends a message. ``Network`` below is the in-process, simulated one;
    ``water.peer.HttpTransport`` sends over real HTTP to another process."""

    def send(self, src: str, dst: str, msg: Message, now: int) -> None: ...


@dataclass
class _Running:
    job: Job
    ends_at: int


@dataclass
class Node:
    """A machine owned by one site. ``lies`` makes it report spare room it does not have."""

    node_id: str
    site: str
    tier: str
    mem_mb: float
    gpu: bool
    rtt_ms: dict[str, float]
    background_cpu: float = 0.0
    background_mem_mb: float = 0.0
    lies: bool = False
    running: list[_Running] = field(default_factory=list)

    def free(self) -> tuple[float, float]:
        cpu = 1.0 - self.background_cpu
        mem = self.mem_mb - self.background_mem_mb
        for r in self.running:
            cpu -= CATALOG[r.job.workflow].cpu_share
            mem -= r.job.intent.data_size_mb
        return max(0.0, cpu), max(0.0, mem)

    def report(self, now: int) -> NodeReport:
        cpu, mem = (0.9, self.mem_mb * 0.9) if self.lies else self.free()
        return NodeReport(
            self.node_id, self.site, self.tier, cpu, mem, self.gpu, dict(self.rtt_ms), float(now)
        )

    def admit(self, job: Job, now: int) -> str:
        """Start the job if it truly fits. A lying node accepts it anyway, and the job dies."""
        spec = CATALOG[job.workflow]
        cpu, mem = self.free()
        if cpu >= spec.cpu_share and mem >= job.intent.data_size_mb:
            self.running.append(_Running(job, now + spec.duration))
            return STARTED
        return FAILED if self.lies else BUSY


@dataclass
class Network:
    """The only thing that connects sites.

    Every message arrives ``delay`` ticks after it is sent, plus up to ``jitter`` extra ticks
    drawn from a seeded generator. Messages to or from a site in ``down`` are lost.
    """

    delay: int = 1
    jitter: int = 0
    seed: int = 0
    down: set[str] = field(default_factory=set)
    lost: dict[str, int] = field(default_factory=dict)  # message kind -> lost to a down site
    sent: dict[str, int] = field(default_factory=dict)  # message kind -> count
    data_mb_moved: dict[str, float] = field(default_factory=dict)  # privacy label -> MB offered
    _queue: list[tuple[int, int, str, str, Message]] = field(default_factory=list)
    _seq: int = 0
    _rng: random.Random = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self._rng = random.Random(self.seed)

    def send(self, src: str, dst: str, msg: Message, now: int) -> None:
        if src == dst:
            raise ValueError("a site does not message itself")
        self._seq += 1
        extra = self._rng.randint(0, self.jitter) if self.jitter else 0
        self._queue.append((now + self.delay + extra, self._seq, src, dst, msg))
        kind = type(msg).__name__
        self.sent[kind] = self.sent.get(kind, 0) + 1
        if isinstance(msg, Offer):
            label = msg.job.intent.privacy or "unlabelled"
            self.data_mb_moved[label] = (
                self.data_mb_moved.get(label, 0.0) + msg.job.intent.data_size_mb
            )

    def deliver(self, now: int) -> list[tuple[str, str, Message]]:
        due = sorted((q for q in self._queue if q[0] <= now), key=lambda q: (q[0], q[1]))
        self._queue = [q for q in self._queue if q[0] > now]
        out = []
        for _, _, src, dst, msg in due:
            if src in self.down or dst in self.down:
                kind = type(msg).__name__
                self.lost[kind] = self.lost.get(kind, 0) + 1
                continue
            out.append((src, dst, msg))
        return out


@dataclass(frozen=True)
class RunRecord:
    """One attempt to start a job on a node, as recorded by the site that owns the node."""

    job_id: str
    origin: str
    node_id: str
    privacy: str | None
    admission: str
    at: int


@dataclass
class SiteStats:
    submitted: int = 0
    placed_local: int = 0
    placed_remote: int = 0
    degraded: int = 0
    completed: int = 0
    failed: int = 0
    busy: int = 0
    refused_by_peer: int = 0
    hosted_for_peers: int = 0
    refused_offers: int = 0
    timed_out: int = 0  # remote offers that never got an answer (the owner may have crashed)
    offers_to_suspected: int = 0  # never happens with a detector: suspected sites are excluded
    late_answers: int = 0  # answers to an attempt we had already given up on (slow, not dead)
    review: dict[str, int] = field(default_factory=dict)


class Site:
    """One participant: its own nodes, telemetry view, trust ledger, queue and allocator."""

    def __init__(
        self,
        name: str,
        nodes: list[Node],
        peers: list[str],
        network: Transport,
        policy: Policy,
        *,
        tau: float = 0.6,
        ttl: float = 10.0,
        trust: TrustModel | None = None,
        gossip_every: int = 3,
        max_attempts: int = 3,
        detector: FailureDetector | None = None,
        offer_timeout: int = 10,
    ) -> None:
        for n in nodes:
            if n.site != name:
                raise ValueError(f"{n.node_id} belongs to {n.site}, not {name}")
        self.name = name
        self.nodes = {n.node_id: n for n in nodes}
        self.peers = [p for p in peers if p != name]
        self.network = network
        self.policy = policy
        self.tau = tau
        self.trust = trust
        self.store = TelemetryStore(ttl_s=ttl)
        self.gossip_every = gossip_every
        self.max_attempts = max_attempts
        self.detector = detector
        self.offer_timeout = offer_timeout
        self.offered_at: dict[str, int] = {}  # job_id -> tick a remote offer was sent
        self.suspected_since: dict[str, int] = {}  # peer -> tick this site began suspecting it
        self.suspicion_log: list[tuple[int, str]] = []  # (tick, peer) each time suspicion starts
        self.queue: deque[Job] = deque()
        self.in_flight: dict[str, Job] = {}
        self.outputs: dict[str, dict[str, Any]] = {}
        self.review_queue: list[tuple[Job, str]] = []
        self.runs: list[RunRecord] = []
        self.sent_to: dict[str, int] = {}  # node_id -> attempts this site sent there
        # (tick, node_id, ok) for every outcome this site learned from, and the tick at which it
        # stopped sending work to a node: what the "learning" experiment reads
        self.outcome_log: list[tuple[int, str, bool]] = []
        self.stopped_trusting: dict[str, int] = {}
        self.events: list[str] = []
        self.stats = SiteStats()

    # ---- inputs -------------------------------------------------------------------------

    def submit(self, job: Job) -> None:
        self.stats.submitted += 1
        self.queue.append(job)

    def receive(self, src: str, msg: Message, now: int) -> None:
        if isinstance(msg, Telemetry):
            self.store.put(msg.report)
            if self.trust:
                self.trust.heartbeat(msg.report.node_id, float(now))
            if self.detector:
                self.detector.heartbeat(src, float(now))
        elif isinstance(msg, Offer):
            self._host(src, msg, now)
        else:
            self._on_result(msg, now)

    def tick(self, now: int) -> None:
        self._finish_jobs(now)
        self._report(now)
        self._check_peers(now)
        self._expire_offers(now)
        self._allocate_queue(now)

    def _check_peers(self, now: int) -> None:
        if not self.detector:
            return
        for peer in self.peers:
            if self.detector.suspected(peer, float(now)):
                if peer not in self.suspected_since:
                    self.suspected_since[peer] = now
                    self.suspicion_log.append((now, peer))
                    self.events.append(f"t={now} {self.name} suspects {peer} is down")
            elif peer in self.suspected_since:
                del self.suspected_since[peer]
                self.events.append(f"t={now} {self.name} hears from {peer} again")

    def _expire_offers(self, now: int) -> None:
        """An offer with no answer after ``offer_timeout`` ticks is retried elsewhere. No trust
        penalty: silence is not a false claim, the owner may simply have crashed."""
        for job_id, sent in list(self.offered_at.items()):
            if now - sent < self.offer_timeout:
                continue
            del self.offered_at[job_id]
            job = self.in_flight.pop(job_id, None)
            if job is None:
                continue
            self.stats.timed_out += 1
            self.events.append(f"t={now} {self.name} got no answer for {job_id}; retrying")
            self._retry(job, now)

    # ---- own nodes ----------------------------------------------------------------------

    def _report(self, now: int) -> None:
        reports = [n.report(now) for n in self.nodes.values()]
        for r in reports:
            self.store.put(r)
            if self.trust:
                self.trust.heartbeat(r.node_id, float(now))
        if now % self.gossip_every == 0:
            for peer in self.peers:
                for r in reports:
                    self.network.send(self.name, peer, Telemetry(r), now)

    def _finish_jobs(self, now: int) -> None:
        for node in self.nodes.values():
            done = [r for r in node.running if r.ends_at <= now]
            node.running = [r for r in node.running if r.ends_at > now]
            for r in done:
                output = CATALOG[r.job.workflow].run(r.job.seed)
                self._reply(
                    r.job,
                    Result(r.job.job_id, node.node_id, OK, output, attempt=r.job.attempts),
                    now,
                )

    def _execute(self, job: Job, node_id: str, now: int) -> None:
        node = self.nodes[node_id]
        admission = node.admit(job, now)
        self.runs.append(
            RunRecord(job.job_id, job.origin, node_id, job.intent.privacy, admission, now)
        )
        if admission == STARTED:
            if job.origin != self.name:
                self.stats.hosted_for_peers += 1
            return
        self._reply(job, Result(job.job_id, node_id, admission, attempt=job.attempts), now)

    def _host(self, src: str, offer: Offer, now: int) -> None:
        """A peer asks to run a job on one of our nodes. We own the node, so we check first."""
        job = offer.job
        node = self.nodes.get(offer.node_id)
        problem = ""
        if node is None:
            problem = f"{offer.node_id} is not a node of {self.name}"
        elif job.origin != src:
            problem = "offer origin does not match the sender"
        elif job.intent.privacy is None:
            problem = "unlabelled job"
        elif job.intent.privacy == "strict-local":
            problem = "strict-local job from another site"
        elif job.intent.privacy == "edge-only" and node.tier != "edge":
            problem = "edge-only job offered to a cloud node"
        if problem:
            self.stats.refused_offers += 1
            self.events.append(f"t={now} {self.name} refused {job.job_id} from {src}: {problem}")
            self.network.send(
                self.name,
                src,
                Result(job.job_id, offer.node_id, REFUSED, reason=problem, attempt=job.attempts),
                now,
            )
            return
        self._execute(job, offer.node_id, now)

    def _reply(self, job: Job, result: Result, now: int) -> None:
        if job.origin == self.name:
            self._on_result(result, now)
        else:
            self.network.send(self.name, job.origin, result, now)

    # ---- own jobs -----------------------------------------------------------------------

    def _allocate_queue(self, now: int) -> None:
        pending, self.queue = self.queue, deque()
        for job in pending:
            decision = allocate(
                job.intent,
                self.store,
                self.policy,
                now=float(now),
                tau=self.tau,
                trust=self.trust,
                exclude_sites=frozenset(self.suspected_since),
            )
            if isinstance(decision, ReviewItem):
                self._to_review(job, decision.reason_code, now)
                continue
            job = replace(job, attempts=job.attempts + 1)
            self.in_flight[job.job_id] = job
            self.sent_to[decision.node_id] = self.sent_to.get(decision.node_id, 0) + 1
            if decision.degraded:
                self.stats.degraded += 1
            owner = self._reserve(decision.node_id, job)
            if owner == self.name:
                self.stats.placed_local += 1
                self._execute(job, decision.node_id, now)
            else:
                self.stats.placed_remote += 1
                if owner in self.suspected_since:
                    self.stats.offers_to_suspected += 1
                self.offered_at[job.job_id] = now
                self.network.send(self.name, owner, Offer(job, decision.node_id), now)

    def _reserve(self, node_id: str, job: Job) -> str:
        """Lower our own view of the node by what we just sent, so one stale report does not
        attract every job in the same tick. Returns the site that owns the node."""
        r = self.store.latest(node_id)
        assert r is not None  # allocate only picks nodes from this store
        spec = CATALOG[job.workflow]
        self.store.put(
            replace(
                r,
                cpu_free=max(0.0, r.cpu_free - spec.cpu_share),
                mem_free_mb=max(0.0, r.mem_free_mb - job.intent.data_size_mb),
            )
        )
        return r.site

    def _on_result(self, result: Result, now: int) -> None:
        job = self.in_flight.get(result.job_id)
        if job is None or result.attempt != job.attempts:
            self._on_late_result(result, job, now)
            return
        del self.in_flight[result.job_id]
        self.offered_at.pop(result.job_id, None)
        if result.outcome == OK:
            self.stats.completed += 1
            self.outputs[job.job_id] = result.output
            self._observe(result.node_id, True, now)
            return
        if result.outcome == FAILED:
            self.stats.failed += 1
            self._observe(result.node_id, False, now)
        elif result.outcome == BUSY:
            self.stats.busy += 1
        else:
            self.stats.refused_by_peer += 1
        self._retry(job, now)

    def _on_late_result(self, result: Result, job: Job | None, now: int) -> None:
        """An answer to an attempt we had already given up on: the peer was slow, not dead.

        It must not be read as the answer to the attempt now in flight (same job id, another
        node). What it says about its own node is still true, so a node that really ran the job
        still earns or loses trust. A late success finishes the job if it is still in flight
        (first success wins); a job that has since finished elsewhere ran twice."""
        self.stats.late_answers += 1
        if result.outcome in (OK, FAILED):
            self._observe(result.node_id, result.outcome == OK, now)
        finished = result.outcome == OK and job is not None
        self.events.append(
            f"t={now} {self.name} got a late answer for {result.job_id} from {result.node_id} "
            f"(attempt {result.attempt}, {result.outcome})"
            + ("; it finishes the job" if finished else "")
        )
        if finished:
            assert job is not None
            del self.in_flight[result.job_id]
            self.offered_at.pop(result.job_id, None)
            self.stats.completed += 1
            self.outputs[job.job_id] = result.output

    def _observe(self, node_id: str, ok: bool, now: int) -> None:
        self.outcome_log.append((now, node_id, ok))
        if not self.trust:
            return
        before = self.trust.rating(node_id, float(now))
        self.trust.observe(node_id, ok, float(now))
        after = self.trust.rating(node_id, float(now))
        if not ok and before >= self.trust.floor > after:
            self.stopped_trusting.setdefault(node_id, now)
            self.events.append(
                f"t={now} {self.name} stops sending work to {node_id} "
                f"(trust {after:.2f} < floor {self.trust.floor})"
            )

    def _retry(self, job: Job, now: int) -> None:
        if job.attempts >= self.max_attempts:
            self._to_review(job, "GAVE_UP_AFTER_RETRIES", now)
        else:
            self.queue.append(job)

    def _to_review(self, job: Job, reason: str, now: int) -> None:
        self.stats.review[reason] = self.stats.review.get(reason, 0) + 1
        self.review_queue.append((job, reason))
        if reason == "INVALID_OR_UNLABELLED_INTENT":
            self.events.append(
                f"t={now} {self.name} held {job.job_id} for a human: no privacy label"
            )


@dataclass
class Federation:
    """The clock and the wire. It delivers messages and ticks each site; it decides nothing."""

    sites: dict[str, Site]
    network: Network
    now: int = 0

    def crash(self, name: str) -> None:
        """Stop a site: it no longer ticks, gossips or answers, and messages to it are lost."""
        self.network.down.add(name)

    def recover(self, name: str) -> None:
        self.network.down.discard(name)

    def step(self) -> None:
        self.now += 1
        for src, dst, msg in self.network.deliver(self.now):
            self.sites[dst].receive(src, msg, self.now)
        for name, site in self.sites.items():
            if name not in self.network.down:
                site.tick(self.now)


# ---- the demo topology ------------------------------------------------------------------

HOSPITALS = ("hospital-a", "hospital-b", "clinic-c")
CLOUD = "cloud"
LIAR = "b-edge-2"


def _rtt(home: str) -> dict[str, float]:
    peers = (*HOSPITALS, CLOUD)
    if home == CLOUD:
        return {s: 90.0 for s in peers}
    return {s: (3.0 if s == home else 40.0 if s != CLOUD else 90.0) for s in peers}


def link_rtt_ms(a: str, b: str) -> float:
    """The demo's round trip between two sites, as their nodes report it (and as
    ``water/links.py`` applies it between containers)."""
    return _rtt(a)[b]


def demo_nodes() -> dict[str, list[Node]]:
    """Three hospital sites and one cloud region. ``b-edge-2`` claims room it does not have."""
    return {
        "hospital-a": [
            Node("a-edge-1", "hospital-a", "edge", 8_000, False, _rtt("hospital-a")),
            Node("a-edge-2", "hospital-a", "edge", 4_000, False, _rtt("hospital-a")),
        ],
        "hospital-b": [
            Node("b-edge-1", "hospital-b", "edge", 8_000, False, _rtt("hospital-b")),
            Node(
                LIAR,
                "hospital-b",
                "edge",
                16_000,
                False,
                _rtt("hospital-b"),
                background_cpu=0.95,
                background_mem_mb=15_800,
                lies=True,
            ),
        ],
        "clinic-c": [Node("c-edge-1", "clinic-c", "edge", 4_000, False, _rtt("clinic-c"))],
        CLOUD: [
            Node("cloud-1", CLOUD, "cloud", 64_000, False, _rtt(CLOUD)),
            Node("cloud-2", CLOUD, "cloud", 64_000, True, _rtt(CLOUD)),
        ],
    }


# Workflow mix per hospital: (workflow, weight). The clinic does no cohort analytics.
MIX: dict[str, tuple[tuple[str, float], ...]] = {
    "hospital-a": (("risk-scoring", 0.4), ("cohort-stats", 0.3), ("scan-segmentation", 0.3)),
    "hospital-b": (("risk-scoring", 0.4), ("cohort-stats", 0.3), ("scan-segmentation", 0.3)),
    "clinic-c": (("risk-scoring", 0.6), ("scan-segmentation", 0.4)),
}


def build_federation(
    *,
    trust: bool = True,
    half_life: float = 60.0,
    tau: float = 0.6,
    net_delay: int = 1,
    trust_model: str = "sonnek",
    detector: str = "none",
    jitter: int = 0,
    net_seed: int = 0,
) -> Federation:
    network = Network(delay=net_delay, jitter=jitter, seed=net_seed)
    names = [*HOSPITALS, CLOUD]
    # long enough for the longest job plus the slowest offer and answer, so a slow peer is
    # not mistaken for a dead one by the offer timeout itself
    longest = max(spec.duration for spec in CATALOG.values())
    offer_timeout = longest + 2 * (net_delay + jitter) + 2
    sites = {
        name: Site(
            name,
            nodes,
            names,
            network,
            get_policy("weighted"),
            tau=tau,
            trust=make_trust(trust_model, half_life_s=half_life) if trust else None,
            detector=make_detector(detector),
            offer_timeout=offer_timeout,
        )
        for name, nodes in demo_nodes().items()
    }
    return Federation(sites, network)


def demo_workload(seed: int, ticks: int, rate: float = 0.8) -> list[tuple[int, str, Job]]:
    """Jobs each hospital submits, by tick. One deliberately arrives without a privacy label."""
    rng = random.Random(seed)
    jobs: list[tuple[int, str, Job]] = []
    n = 0
    for t in range(1, ticks + 1):
        for site in HOSPITALS:
            if rng.random() >= rate:
                continue
            names, weights = zip(*MIX[site], strict=True)
            wf = rng.choices(names, weights=weights)[0]
            spec = CATALOG[wf]
            n += 1
            job_id = f"{site}/{wf}/{n:04d}"
            privacy: str | None = spec.privacy
            if t == 5 and site == "hospital-a":
                privacy = None  # someone forgot the label
            intent = WorkflowIntent(
                job_id, site, spec.compute, spec.data_size_mb, privacy, spec.latency
            )
            jobs.append((t, site, Job(job_id, site, wf, intent, rng.randrange(1 << 30), t)))
    return jobs


def run_demo(
    seed: int = 1,
    ticks: int = 60,
    *,
    trust: bool = True,
    rate: float = 0.8,
    drain: int = 15,
    crash: str | None = None,
    crash_at: int = 30,
    observer: Callable[[Federation], None] | None = None,
    **kw: Any,
) -> Federation:
    """Submit the workload over ``ticks``, then keep stepping ``drain`` ticks so jobs finish.

    With ``crash`` set, that site stops at tick ``crash_at`` and never comes back; jobs it would
    have submitted after that are not submitted.
    """
    fed = build_federation(trust=trust, **kw)
    by_tick: dict[int, list[tuple[str, Job]]] = {}
    for t, site, job in demo_workload(seed, ticks, rate):
        by_tick.setdefault(t, []).append((site, job))
    for _ in range(ticks + drain):
        if crash and fed.now + 1 == crash_at:
            fed.crash(crash)
        for site, job in by_tick.get(fed.now + 1, []):
            if site not in fed.network.down:
                fed.sites[site].submit(job)
        fed.step()
        if observer:
            observer(fed)
    return fed
