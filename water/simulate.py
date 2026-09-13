"""Evaluation harness: how good are the allocator's decisions, and does it say when it is unsure?

Scenarios inject the failures nobody plans for:
  baseline        every node reports on time and truthfully
  stale           a share of nodes stop reporting; their last report ages past the TTL
  liar            a share of nodes over-report free CPU and memory
  unlabelled      a share of intents arrive without a privacy label

Metrics (ground truth is the simulator's hidden state):
  placed / review / degraded   how decisions split
  privacy_violation            placed on a node the TRUE privacy label forbids (must be 0)
  misallocation                placed on a node whose TRUE state cannot run it
  silent_misallocation         misallocation on a placement NOT marked degraded (the bad kind)

Run:  python -m water.simulate --scenario all --seed 1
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

SITES = ("site-a", "site-b", "site-c")
TTL_S = 30.0


@dataclass
class TrueNode:
    report: NodeReport  # what the node claims
    true_cpu_free: float  # what is actually true
    true_mem_free_mb: float
    reporting: bool = True


@dataclass
class Metrics:
    n: int = 0
    placed: int = 0
    review: int = 0
    degraded: int = 0
    privacy_violation: int = 0
    misallocation: int = 0
    silent_misallocation: int = 0
    review_reasons: dict[str, int] = field(default_factory=dict)

    def rate(self, k: int) -> float:
        return k / self.n if self.n else 0.0


def build_fleet(rng: random.Random, n_edge_per_site: int = 3, n_cloud: int = 4) -> list[TrueNode]:
    fleet: list[TrueNode] = []
    for site in SITES:
        for i in range(n_edge_per_site):
            cpu = rng.uniform(0.1, 0.9)
            mem = rng.uniform(2_000, 16_000)
            rtt = {s: (rng.uniform(2, 8) if s == site else rng.uniform(40, 120)) for s in SITES}
            rep = NodeReport(f"{site}-edge-{i}", site, "edge", cpu, mem, gpu=(i == 0), rtt_ms=rtt)
            fleet.append(TrueNode(rep, cpu, mem))
    for i in range(n_cloud):
        cpu = rng.uniform(0.3, 1.0)
        mem = rng.uniform(32_000, 128_000)
        rtt = {s: rng.uniform(60, 200) for s in SITES}
        rep = NodeReport(f"cloud-{i}", "cloud", "cloud", cpu, mem, gpu=True, rtt_ms=rtt)
        fleet.append(TrueNode(rep, cpu, mem))
    return fleet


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
    name: str, seed: int, n_intents: int = 400, policy_name: str = "weighted", tau: float = 0.6
) -> Metrics:
    rng = random.Random(seed)
    fleet = build_fleet(rng)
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
            node.true_cpu_free = 0.02
            node.true_mem_free_mb = 100.0  # claims stay as originally reported: it lies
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
        # nodes that still report do so every 10 s; silent nodes keep their old report
        if i % 10 == 0:
            for node in fleet:
                if node.reporting or i == 0:
                    r = node.report
                    store.put(
                        NodeReport(
                            r.node_id,
                            r.site,
                            r.tier,
                            r.cpu_free,
                            r.mem_free_mb,
                            r.gpu,
                            r.rtt_ms,
                            reported_at=now,
                        )
                    )
        intent, true_priv = make_intent(rng, i, unlabelled_share)
        decision = allocate(intent, store, policy, now=now, tau=tau)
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
        if cannot_run(intent, node):
            m.misallocation += 1
            if not decision.degraded:
                m.silent_misallocation += 1
    return m


def render(results: dict[str, Metrics]) -> str:
    lines = [
        "| scenario | n | placed | review | degraded | privacy viol. | misalloc. | SILENT misalloc. | review reasons |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for name, m in results.items():
        reasons = ", ".join(f"{k}={v}" for k, v in sorted(m.review_reasons.items()))
        lines.append(
            f"| {name} | {m.n} | {m.placed} | {m.review} | {m.degraded} | "
            f"{m.rate(m.privacy_violation):.1%} | {m.rate(m.misallocation):.1%} | "
            f"{m.rate(m.silent_misallocation):.1%} | {reasons} |"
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
    ap.add_argument("--scenario", default="all", help="baseline|stale|liar|unlabelled|all")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--n", type=int, default=400)
    ap.add_argument("--policy", default="weighted")
    ap.add_argument("--tau", type=float, default=0.6)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    names = ["baseline", "stale", "liar", "unlabelled"] if a.scenario == "all" else [a.scenario]
    results = {n: run_scenario(n, a.seed, a.n, a.policy, a.tau) for n in names}
    if a.json:
        print(json.dumps({k: vars(v) for k, v in results.items()}, indent=2))
    else:
        print(render(results))
    return 0


if __name__ == "__main__":
    sys.exit(main())
