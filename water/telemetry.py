"""Node telemetry with declared freshness.

A report older than ``ttl_s`` is not silently used and not silently dropped. It is
marked ``stale`` and carried into the decision, where it forces a declared-degraded
placement or an abstention. Only beyond ``2 * ttl_s`` is a node considered gone.
"""

from __future__ import annotations

from dataclasses import dataclass, field

FRESH, STALE, EXPIRED = "fresh", "stale", "expired"


@dataclass(frozen=True)
class NodeReport:
    node_id: str
    site: str
    tier: str  # "edge" | "cloud"
    cpu_free: float  # 0..1
    mem_free_mb: float
    gpu: bool
    rtt_ms: dict[str, float] = field(default_factory=dict)  # origin_site -> ms
    reported_at: float = 0.0


@dataclass(frozen=True)
class NodeView:
    report: NodeReport
    age_s: float
    freshness: str

    @property
    def node_id(self) -> str:
        return self.report.node_id


class TelemetryStore:
    def __init__(self, ttl_s: float) -> None:
        if ttl_s <= 0:
            raise ValueError("ttl_s must be positive")
        self.ttl_s = ttl_s
        self._reports: dict[str, NodeReport] = {}

    def put(self, report: NodeReport) -> None:
        current = self._reports.get(report.node_id)
        if current is None or report.reported_at >= current.reported_at:
            self._reports[report.node_id] = report

    def latest(self, node_id: str) -> NodeReport | None:
        """The most recent report for one node, whatever its age."""
        return self._reports.get(node_id)

    def snapshot(self, now: float) -> list[NodeView]:
        """Every known node with its declared freshness at ``now``; expired ones excluded."""
        views: list[NodeView] = []
        for r in self._reports.values():
            age = now - r.reported_at
            if age <= self.ttl_s:
                views.append(NodeView(r, age, FRESH))
            elif age <= 2 * self.ttl_s:
                views.append(NodeView(r, age, STALE))
        return sorted(views, key=lambda v: v.node_id)
