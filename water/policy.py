"""Pluggable allocation policies: hard filter first, then score.

The filter is where privacy lives. ``strict-local`` removes every node outside the
origin site before any scoring happens; ``edge-only`` removes cloud tiers. A policy
may add preferences in ``score`` but may never relax the filter.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Protocol

from water.intents import WorkflowIntent
from water.telemetry import STALE, NodeView


@dataclass(frozen=True)
class Rejection:
    node_id: str
    reason: str


def hard_filter(
    intent: WorkflowIntent, nodes: list[NodeView]
) -> tuple[list[NodeView], list[Rejection]]:
    """Constraints every policy must honour. Returns (candidates, rejections)."""
    keep: list[NodeView] = []
    out: list[Rejection] = []
    for v in nodes:
        r = v.report
        if intent.privacy == "strict-local" and r.site != intent.origin_site:
            out.append(Rejection(r.node_id, "privacy:strict-local forbids other sites"))
        elif intent.privacy == "edge-only" and r.tier != "edge":
            out.append(Rejection(r.node_id, "privacy:edge-only forbids cloud tier"))
        elif intent.compute == "gpu" and not r.gpu:
            out.append(Rejection(r.node_id, "compute:gpu requires a GPU node"))
        elif r.mem_free_mb < intent.data_size_mb:
            out.append(Rejection(r.node_id, "data does not fit in free memory"))
        else:
            keep.append(v)
    return keep, out


class Policy(Protocol):
    name: str

    def score(self, intent: WorkflowIntent, node: NodeView) -> float:
        """Higher is better; must be in [0, 1]."""
        ...


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    try:
        return float(raw) if raw not in (None, "") else default
    except ValueError:
        return default


@dataclass
class WeightedPolicy:
    """cpu headroom, proximity, tier fit, with a penalty for stale telemetry."""

    name: str = "weighted"
    w_cpu: float = _env_float("WATER_W_CPU", 0.4)
    w_rtt: float = _env_float("WATER_W_RTT", 0.4)
    w_tier: float = _env_float("WATER_W_TIER", 0.2)
    rtt_ref_ms: float = _env_float("WATER_RTT_REF_MS", 50.0)
    stale_penalty: float = _env_float("WATER_STALE_PENALTY", 0.5)

    def score(self, intent: WorkflowIntent, node: NodeView) -> float:
        r = node.report
        rtt = r.rtt_ms.get(intent.origin_site, self.rtt_ref_ms * 4)
        rtt_score = 1.0 / (1.0 + rtt / self.rtt_ref_ms)
        if intent.latency == "interactive":
            tier_score = 1.0 if r.tier == "edge" else 0.3
        elif intent.compute == "cpu-heavy" or intent.compute == "gpu":
            tier_score = 1.0 if r.tier == "cloud" else 0.6
        else:
            tier_score = 0.8
        s = (
            self.w_cpu * max(0.0, min(1.0, r.cpu_free))
            + self.w_rtt * rtt_score
            + self.w_tier * tier_score
        )
        total_w = self.w_cpu + self.w_rtt + self.w_tier
        s = s / total_w if total_w > 0 else 0.0
        if node.freshness == STALE:
            s *= self.stale_penalty
        return max(0.0, min(1.0, s))


@dataclass
class LatencyFirstPolicy:
    name: str = "latency-first"
    rtt_ref_ms: float = 50.0

    def score(self, intent: WorkflowIntent, node: NodeView) -> float:
        rtt = node.report.rtt_ms.get(intent.origin_site, self.rtt_ref_ms * 4)
        s = 1.0 / (1.0 + rtt / self.rtt_ref_ms)
        return s * (0.5 if node.freshness == STALE else 1.0)


_REGISTRY: dict[str, type] = {}


def register_policy(cls: type) -> type:
    _REGISTRY[cls().name] = cls
    return cls


register_policy(WeightedPolicy)
register_policy(LatencyFirstPolicy)


def get_policy(name: str | None = None) -> Policy:
    key = name or os.getenv("WATER_POLICY") or "weighted"
    cls = _REGISTRY.get(key)
    if cls is None:
        raise ValueError(f"unknown policy {key!r}; registered: {sorted(_REGISTRY)}")
    policy: Policy = cls()
    return policy
