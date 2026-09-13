"""water: an allocation core for healthcare workflows across an edge-to-cloud continuum.

Platform-agnostic by construction. A *workflow* is an intent (privacy, latency, compute,
data size), never a specific tool. A *node* is a telemetry report with a declared
freshness. A *policy* filters hard constraints then scores. The allocator either places
with a confidence, or abstains to human review, and every decision carries an audit
envelope that says what was known, how fresh it was, and why the decision was made.
"""

from water.decision import Placement, ReviewItem, allocate
from water.intents import WorkflowIntent, validate_intent
from water.policy import Policy, get_policy, register_policy
from water.telemetry import NodeReport, NodeView, TelemetryStore

__all__ = [
    "NodeReport",
    "NodeView",
    "Placement",
    "Policy",
    "ReviewItem",
    "TelemetryStore",
    "WorkflowIntent",
    "allocate",
    "get_policy",
    "register_policy",
    "validate_intent",
]
