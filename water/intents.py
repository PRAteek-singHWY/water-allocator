"""Workflow intents: what a workflow needs, with no reference to what it is."""

from __future__ import annotations

from dataclasses import dataclass, field

PRIVACY_LEVELS = ("strict-local", "edge-only", "any")
LATENCY_CLASSES = ("interactive", "batch", "best-effort")
COMPUTE_CLASSES = ("cpu-light", "cpu-heavy", "gpu")


@dataclass(frozen=True)
class WorkflowIntent:
    """Declarative requirements of one workflow run.

    ``privacy`` may be None to model the real case of an unlabelled workflow; the
    allocator treats that as a reason to abstain, never as permission.
    """

    workflow_id: str
    origin_site: str
    compute: str
    data_size_mb: float
    privacy: str | None = None
    latency: str = "batch"
    tags: tuple[str, ...] = field(default_factory=tuple)


def validate_intent(intent: WorkflowIntent) -> list[str]:
    """Return human-readable problems; empty list means the intent is well-formed."""
    problems: list[str] = []
    if not intent.workflow_id:
        problems.append("workflow_id is empty")
    if not intent.origin_site:
        problems.append("origin_site is empty")
    if intent.privacy is None:
        problems.append("privacy label missing")
    elif intent.privacy not in PRIVACY_LEVELS:
        problems.append(f"privacy {intent.privacy!r} not in {PRIVACY_LEVELS}")
    if intent.latency not in LATENCY_CLASSES:
        problems.append(f"latency {intent.latency!r} not in {LATENCY_CLASSES}")
    if intent.compute not in COMPUTE_CLASSES:
        problems.append(f"compute {intent.compute!r} not in {COMPUTE_CLASSES}")
    if intent.data_size_mb < 0:
        problems.append("data_size_mb is negative")
    return problems
