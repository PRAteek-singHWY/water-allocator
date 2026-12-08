"""The allocation decision: place with a confidence, or abstain to a human.

Rules, in order:
1. A malformed or unlabelled intent is never placed. It goes to review with the problems
   attached. Missing privacy is not "any"; it is "unknown".
2. Hard constraints remove nodes before any scoring.
3. Confidence comes from the winner's score and its margin over the runner-up. Below
   ``tau`` the placement goes to review with the ranked candidates attached, so the
   reviewer sees the same evidence the allocator saw.
4. If the winning node's telemetry is stale, the placement is still allowed above tau
   but is marked ``degraded`` with the reason. A degraded placement must never look
   identical to a clean one downstream.

5. With a trust model (``water/trust.py``: decayed Sonnek or Viseu's Proof of Trust), a node
   whose rating is below the model's floor is not given new work, candidates are ranked by
   score times rating, and a placement on a node rated below ``caution`` is declared
   degraded. Without a trust model the allocator behaves exactly as before.
6. Nodes at a site the caller suspects is down (``exclude_sites``, from a failure detector in
   ``water/failure.py``) are removed like a hard constraint. A crashed site is not a lying one,
   so this never touches trust.

The confidence here is a heuristic. Calibrating it (temperature scaling against
labelled outcomes, ECE gate) is the next step once decisions have ground truth.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from typing import Any

from water.intents import WorkflowIntent, validate_intent
from water.policy import Policy, hard_filter
from water.telemetry import STALE, NodeView, TelemetryStore
from water.trust import NEUTRAL, TrustModel

DEFAULT_TAU = 0.6


@dataclass(frozen=True)
class Candidate:
    node_id: str
    score: float
    freshness: str
    age_s: float
    trust: float = NEUTRAL


@dataclass(frozen=True)
class Placement:
    workflow_id: str
    node_id: str
    confidence: float
    degraded: bool
    degraded_reasons: tuple[str, ...]
    audit: dict[str, Any]


@dataclass(frozen=True)
class ReviewItem:
    workflow_id: str
    reason_code: str
    problems: tuple[str, ...]
    candidates: tuple[Candidate, ...]
    audit: dict[str, Any] = field(default_factory=dict)


def _confidence(ranked: list[Candidate]) -> float:
    """Confidence that the winner is a *good* placement, not that it is the *unique* one.

    Two equally good fresh nodes are indifference, not doubt, so the runner-up margin is
    recorded in the audit but does not lower confidence. What lowers it: a weak absolute
    score (no node fits well) and stale telemetry (already discounted by the policy).
    """
    if not ranked:
        return 0.0
    return max(0.0, min(1.0, ranked[0].score))


def allocate(
    intent: WorkflowIntent,
    store: TelemetryStore,
    policy: Policy,
    now: float,
    tau: float = DEFAULT_TAU,
    trust: TrustModel | None = None,
    exclude_sites: frozenset[str] = frozenset(),
) -> Placement | ReviewItem:
    nodes: list[NodeView] = store.snapshot(now)
    audit: dict[str, Any] = {
        "intent": asdict(intent),
        "now": now,
        "policy": policy.name,
        "tau": tau,
        "ttl_s": store.ttl_s,
        "nodes_seen": len(nodes),
    }

    problems = validate_intent(intent)
    if problems:
        audit["outcome"] = "review"
        audit["reason_code"] = "INVALID_OR_UNLABELLED_INTENT"
        return ReviewItem(
            intent.workflow_id, "INVALID_OR_UNLABELLED_INTENT", tuple(problems), (), audit
        )

    candidates, rejections = hard_filter(intent, nodes)
    audit["rejected"] = [asdict(r) for r in rejections]
    if exclude_sites:
        audit["suspected_down"] = sorted(exclude_sites)
        audit["rejected"] += [
            {"node_id": v.node_id, "reason": f"site {v.report.site} suspected down"}
            for v in candidates
            if v.report.site in exclude_sites
        ]
        candidates = [v for v in candidates if v.report.site not in exclude_sites]

    scored = [
        Candidate(
            v.node_id,
            policy.score(intent, v),
            v.freshness,
            v.age_s,
            trust.rating(v.node_id, now) if trust else NEUTRAL,
        )
        for v in candidates
    ]
    if trust:
        audit["trust"] = trust.describe()
        distrusted = [c for c in scored if c.trust < trust.floor]
        audit["rejected"] += [
            {"node_id": c.node_id, "reason": f"trust:{c.trust:.2f} below floor {trust.floor}"}
            for c in distrusted
        ]
        scored = [c for c in scored if c.trust >= trust.floor]
        # Rank by fit times earned trust; confidence below still reads the policy fit alone,
        # so a well-trusted node is preferred but a poor fit is not dressed up as a good one.
        ranked = sorted(scored, key=lambda c: c.score * c.trust, reverse=True)
    else:
        ranked = sorted(scored, key=lambda c: c.score, reverse=True)
    audit["ranked"] = [asdict(c) for c in ranked]

    if not ranked:
        audit["outcome"] = "review"
        audit["reason_code"] = "NO_ELIGIBLE_NODE"
        return ReviewItem(
            intent.workflow_id,
            "NO_ELIGIBLE_NODE",
            ("no node satisfies the hard constraints",),
            (),
            audit,
        )

    conf = _confidence(ranked)
    audit["confidence"] = conf
    winner = ranked[0]

    if conf < tau:
        audit["outcome"] = "review"
        audit["reason_code"] = "LOW_CONFIDENCE"
        return ReviewItem(
            intent.workflow_id,
            "LOW_CONFIDENCE",
            (f"confidence {conf:.3f} < tau {tau}",),
            tuple(ranked),
            audit,
        )

    reasons: list[str] = []
    if winner.freshness == STALE:
        reasons.append(f"winner telemetry stale ({winner.age_s:.0f}s > ttl {store.ttl_s:.0f}s)")
    stale_share = sum(1 for c in ranked if c.freshness == STALE) / len(ranked)
    if stale_share >= 0.5:
        reasons.append(f"{stale_share:.0%} of candidates have stale telemetry")
    if trust and winner.trust < trust.caution:
        reasons.append(f"winner earned trust {winner.trust:.2f} < caution {trust.caution}")

    audit["outcome"] = "placed"
    audit["degraded_reasons"] = reasons
    return Placement(intent.workflow_id, winner.node_id, conf, bool(reasons), tuple(reasons), audit)


def envelope_json(decision: Placement | ReviewItem) -> str:
    """Serialise a decision with its audit for a log, a queue, or a reviewer."""
    return json.dumps(asdict(decision), sort_keys=True, default=str)
