"""Evaluation harness: how good are the allocator's decisions, and does it say when it is unsure?

Scenarios inject the failures nobody plans for:
  baseline        every node reports on time and truthfully
  stale           a share of nodes stop reporting; their last report ages past the TTL
  liar            a share of nodes over-report free CPU and memory
  refuser         a share of nodes report honestly and look healthy, but every job sent to
                  them fails (the case Diomede's architecture notes describe: a node that
                  answers its health checks but refuses uploads). Its reports are true, so no
                  capacity check can catch it; only outcomes can.
  unlabelled      a share of intents arrive without a privacy label

Metrics (ground truth is the simulator's hidden state):
  placed / review / degraded   how decisions split
  privacy_violation            placed on a node the TRUE privacy label forbids (must be 0)
  misallocation                placed on a node whose TRUE state cannot run it
  silent_misallocation         misallocation on a placement NOT marked degraded (the bad kind)

With ``--trust`` every scenario also runs with a trust model (``--trust-model sonnek`` is the
decayed Sonnek ledger, ``viseu`` is Viseu's Proof of Trust, ``hybrid`` is Viseu's penalty with
the ledger's decay): when a placed job's outcome
comes back (``--feedback-delay`` ticks later), the origin site records whether the node's
claim held. No job is re-run anywhere and no data moves; the only evidence is the outcome of
the placement itself. ``misalloc. 2nd half`` shows whether the allocator learned.

Run:  python -m water.simulate --scenario all --seed 1 [--trust [--trust-model viseu]]
Many seeds and every model at once: python -m water.experiments trust
"""

from __future__ import annotations

import argparse
import json
import random
import sys
from dataclasses import dataclass, field

from water.decision import Placement, ReviewItem, allocate
from water.intents import COMPUTE_CLASSES, LATENCY_CLASSES, PRIVACY_LEVELS, WorkflowIntent
from water.policy import get_policy
from water.telemetry import NodeReport, TelemetryStore
from water.traces import TraceFleet, load_normalised
from water.trust import TRUST_MODELS, TrustModel, make_trust

SITES = ("site-a", "site-b", "site-c")
TTL_S = 30.0
SCENARIOS = ("baseline", "stale", "liar", "refuser", "unlabelled")


@dataclass
class TrueNode:
    report: NodeReport  # what the node claims
    true_cpu_free: float  # what is actually true
    true_mem_free_mb: float
    reporting: bool = True
    trace_machine: str | None = None  # when set, load comes from the trace, not random
    mem_capacity_mb: float = 0.0
    lying: bool = False
    refuses: bool = False  # looks healthy, reports the truth, but every job sent to it fails


@dataclass
class Metrics:
    n: int = 0
    placed: int = 0
    review: int = 0
    degraded: int = 0
    privacy_violation: int = 0
    misallocation: int = 0
    silent_misallocation: int = 0
    misallocation_second_half: int = 0
    strict_local_misallocation: int = 0
    honest_excluded: int = 0  # working, truthfully reporting nodes the trust model shut out
    bad_excluded: int = 0  # lying or refusing nodes the trust model ended up refusing to use
    bad_nodes: int = 0
    review_reasons: dict[str, int] = field(default_factory=dict)

    def rate(self, k: int) -> float:
        return k / self.n if self.n else 0.0


def build_fleet(
    rng: random.Random, n_edge_per_site: int = 3, n_cloud: int = 4, trace: TraceFleet | None = None
) -> list[TrueNode]:
    fleet: list[TrueNode] = []
    machines = trace.machine_ids if trace else []
    for site in SITES:
        for i in range(n_edge_per_site):
            cpu = rng.uniform(0.1, 0.9)
            mem = rng.uniform(2_000, 16_000)
            rtt = {s: (rng.uniform(2, 8) if s == site else rng.uniform(40, 120)) for s in SITES}
            rep = NodeReport(f"{site}-edge-{i}", site, "edge", cpu, mem, gpu=(i == 0), rtt_ms=rtt)
            node = TrueNode(rep, cpu, mem, mem_capacity_mb=16_000)
            if machines:
                node.trace_machine = machines[len(fleet) % len(machines)]
            fleet.append(node)
    for i in range(n_cloud):
        cpu = rng.uniform(0.3, 1.0)
        mem = rng.uniform(32_000, 128_000)
        rtt = {s: rng.uniform(60, 200) for s in SITES}
        rep = NodeReport(f"cloud-{i}", "cloud", "cloud", cpu, mem, gpu=True, rtt_ms=rtt)
        node = TrueNode(rep, cpu, mem, mem_capacity_mb=128_000)
        if machines:
            node.trace_machine = machines[len(fleet) % len(machines)]
        fleet.append(node)
    return fleet


def apply_trace(fleet: list[TrueNode], trace: TraceFleet, t_s: float) -> None:
    """Set each traced node's TRUE state from the trace at time t_s.

    What a node *reports* is decided separately by the scenario: an honest node reports this
    truth at its next heartbeat; a lying node keeps reporting its stale, rosy numbers.
    """
    for node in fleet:
        if node.trace_machine is None:
            continue
        cpu_free, mem_free_frac = trace.free(node.trace_machine, t_s)
        node.true_cpu_free = cpu_free
        node.true_mem_free_mb = mem_free_frac * node.mem_capacity_mb


def make_intent(rng: random.Random, i: int, unlabelled_share: float) -> tuple[WorkflowIntent, str]:
    """Returns (intent as submitted, TRUE privacy label)."""
    true_priv = rng.choices(PRIVACY_LEVELS, weights=[0.3, 0.3, 0.4])[0]
    declared: str | None = None if rng.random() < unlabelled_share else true_priv
    intent = WorkflowIntent(
        workflow_id=f"wf-{i:05d}",
        origin_site=rng.choice(SITES),
        compute=rng.choice(COMPUTE_CLASSES),
        data_size_mb=rng.choice([50, 500, 5_000, 20_000]),
        privacy=declared,
        latency=rng.choice(LATENCY_CLASSES),
    )
    return intent, true_priv


def violates_privacy(true_priv: str, intent: WorkflowIntent, node: TrueNode) -> bool:
    if true_priv == "strict-local":
        return node.report.site != intent.origin_site
    if true_priv == "edge-only":
        return node.report.tier != "edge"
    return False


def cannot_run(intent: WorkflowIntent, node: TrueNode) -> bool:
    return node.true_cpu_free < 0.1 or node.true_mem_free_mb < intent.data_size_mb


def run_scenario(
    name: str,
    seed: int,
    n_intents: int = 400,
    policy_name: str = "weighted",
    tau: float = 0.6,
    trace: TraceFleet | None = None,
    trust: TrustModel | None = None,
    feedback_delay: int = 5,
) -> Metrics:
    rng = random.Random(seed)
    pending: list[tuple[int, str, bool]] = []  # (tick the outcome arrives, node, claim held)
    fleet = build_fleet(rng, trace=trace)
    if trace:
        apply_trace(fleet, trace, 0.0)
        for node in fleet:  # first report is honest
            r = node.report
            node.report = NodeReport(
                r.node_id,
                r.site,
                r.tier,
                node.true_cpu_free,
                node.true_mem_free_mb,
                r.gpu,
                r.rtt_ms,
            )
    policy = get_policy(policy_name)
    unlabelled_share = 0.0

    if name == "stale":
        # 60% of nodes go silent AND their real state drifts after the last report,
        # which is what a stale report actually hides.
        for node in rng.sample(fleet, k=(len(fleet) * 3) // 5):
            node.reporting = False
            node.true_cpu_free = 0.02
            node.true_mem_free_mb = 100.0
    elif name == "liar":
        for node in rng.sample(fleet, k=max(1, len(fleet) // 4)):
            node.lying = True
            node.true_cpu_free = 0.02
            node.true_mem_free_mb = 100.0  # claims stay as originally reported: it lies
    elif name == "refuser":
        for node in rng.sample(fleet, k=max(1, len(fleet) // 4)):
            node.refuses = True  # reports stay honest; the node just does not run the work
    elif name == "unlabelled":
        unlabelled_share = 0.25
    elif name != "baseline":
        raise ValueError(f"unknown scenario {name!r}")

    by_id = {n.report.node_id: n for n in fleet}
    store = TelemetryStore(ttl_s=TTL_S)
    m = Metrics()
    now = 0.0
    for i in range(n_intents):
        now += 1.0
        # truth drifts with the trace; honest nodes report the truth every 10 s, a lying node
        # keeps reporting its rosy old claim, and a silent node's last report just ages in the store
        if trace:
            apply_trace([n for n in fleet if not n.lying], trace, now * 60.0)
        if i % 10 == 0:
            for node in fleet:
                if node.reporting or i == 0:
                    r = node.report
                    # the first report is the node's initial claim; drift happens after it
                    stale_claim = node.lying or i == 0
                    cpu = r.cpu_free if stale_claim else node.true_cpu_free
                    mem = r.mem_free_mb if stale_claim else node.true_mem_free_mb
                    store.put(
                        NodeReport(
                            r.node_id, r.site, r.tier, cpu, mem, r.gpu, r.rtt_ms, reported_at=now
                        )
                    )
                    if trust:
                        trust.heartbeat(r.node_id, now)
        if trust:
            for due, nid, ok in [p for p in pending if p[0] <= i]:
                trust.observe(nid, ok, now)
            pending = [p for p in pending if p[0] > i]
        intent, true_priv = make_intent(rng, i, unlabelled_share)
        decision = allocate(intent, store, policy, now=now, tau=tau, trust=trust)
        m.n += 1
        if isinstance(decision, ReviewItem):
            m.review += 1
            m.review_reasons[decision.reason_code] = (
                m.review_reasons.get(decision.reason_code, 0) + 1
            )
            continue
        assert isinstance(decision, Placement)
        m.placed += 1
        node = by_id[decision.node_id]
        if decision.degraded:
            m.degraded += 1
        if violates_privacy(true_priv, intent, node):
            m.privacy_violation += 1
        failed = node.refuses or cannot_run(intent, node)
        if trust:
            pending.append((i + feedback_delay, node.report.node_id, not failed))
        if failed:
            m.misallocation += 1
            if not decision.degraded:
                m.silent_misallocation += 1
            if i >= n_intents // 2:
                m.misallocation_second_half += 1
            if true_priv == "strict-local":
                m.strict_local_misallocation += 1
    m.bad_nodes = sum(1 for n in fleet if n.lying or n.refuses)
    if trust:
        for node in fleet:
            if trust.rating(node.report.node_id, now) < trust.floor:
                if node.lying or node.refuses:
                    m.bad_excluded += 1
                elif node.reporting:
                    m.honest_excluded += 1  # a working, truthful node that lost its work
    return m


def render(results: dict[str, Metrics]) -> str:
    lines = [
        (
            "| scenario | n | placed | review | degraded | privacy viol. | misalloc. "
            "| misalloc. 2nd half | SILENT misalloc. | review reasons |"
        ),
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for name, m in results.items():
        reasons = ", ".join(f"{k}={v}" for k, v in sorted(m.review_reasons.items()))
        half = m.n - m.n // 2
        second = m.misallocation_second_half / half if half else 0.0
        lines.append(
            f"| {name} | {m.n} | {m.placed} | {m.review} | {m.degraded} | "
            f"{m.rate(m.privacy_violation):.1%} | {m.rate(m.misallocation):.1%} | "
            f"{second:.1%} | {m.rate(m.silent_misallocation):.1%} | {reasons} |"
        )
    lines.append("")
    lines.append(
        "privacy viol. = placed where the TRUE label forbids (target 0). "
        "misalloc. = placed on a node that truly cannot run it. "
        "SILENT = misallocation on a placement not marked degraded."
    )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="WATER allocator evaluation harness")
    ap.add_argument("--scenario", default="all", help="baseline|stale|liar|refuser|unlabelled|all")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--n", type=int, default=400)
    ap.add_argument("--policy", default="weighted")
    ap.add_argument("--tau", type=float, default=0.6)
    ap.add_argument("--json", action="store_true")
    ap.add_argument(
        "--trace",
        default=None,
        help="normalised trace CSV (see water/traces.py) for real node load",
    )
    ap.add_argument(
        "--trust",
        action="store_true",
        help="also run every scenario with earned trust (water/trust.py)",
    )
    ap.add_argument("--feedback-delay", type=int, default=5, help="ticks until an outcome is seen")
    ap.add_argument("--half-life", type=float, default=600.0, help="trust half-life in seconds")
    ap.add_argument(
        "--trust-model",
        default="sonnek",
        choices=TRUST_MODELS,
        help=(
            "sonnek: decayed Sonnek ledger (default); viseu: Viseu's Proof of Trust; "
            "hybrid: Viseu's penalty with the ledger's decay"
        ),
    )
    a = ap.parse_args(argv)
    trace = load_normalised(a.trace) if a.trace else None
    names = list(SCENARIOS) if a.scenario == "all" else [a.scenario]
    results: dict[str, Metrics] = {}
    for n in names:
        results[n] = run_scenario(n, a.seed, a.n, a.policy, a.tau, trace=trace)
        if a.trust:
            results[f"{n} + trust ({a.trust_model})"] = run_scenario(
                n,
                a.seed,
                a.n,
                a.policy,
                a.tau,
                trace=trace,
                trust=make_trust(a.trust_model, half_life_s=a.half_life),
                feedback_delay=a.feedback_delay,
            )
    if trace:
        print(f"node load: trace-driven from {trace.source} ({len(trace.machine_ids)} machines)\n")
    if a.json:
        print(json.dumps({k: vars(v) for k, v in results.items()}, indent=2))
    else:
        print(render(results))
    return 0


if __name__ == "__main__":
    sys.exit(main())
