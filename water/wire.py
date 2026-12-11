"""The wire format: the three federation messages as JSON, and back.

A site that receives bytes from another process trusts nothing in them. ``decode`` rebuilds
the message field by field, checks every type, and raises ``WireError`` on anything it does not
recognise (an unknown kind, a missing field, a wrong type, a workflow this build cannot run).
It never fills a gap with a default that could change what the message means: a missing privacy
label stays missing (``None``), so the receiving site still refuses the job.

Every message travels in an envelope that names the format version, the sender and the
addressee, so a message for another site, or from an older build, is rejected before it is
decoded.
"""

from __future__ import annotations

from typing import Any

from water.federation import Job, Message, Offer, Result, Telemetry
from water.intents import WorkflowIntent
from water.telemetry import NodeReport
from water.workflows import CATALOG

WIRE_VERSION = 2  # 2: a Result names the attempt it answers


class WireError(ValueError):
    """A message that cannot be trusted to mean what it seems to mean."""


# ---- encode ------------------------------------------------------------------------------


def _intent(i: WorkflowIntent) -> dict[str, Any]:
    return {
        "workflow_id": i.workflow_id,
        "origin_site": i.origin_site,
        "compute": i.compute,
        "data_size_mb": i.data_size_mb,
        "privacy": i.privacy,
        "latency": i.latency,
        "tags": list(i.tags),
    }


def _job(j: Job) -> dict[str, Any]:
    return {
        "job_id": j.job_id,
        "origin": j.origin,
        "workflow": j.workflow,
        "intent": _intent(j.intent),
        "seed": j.seed,
        "submitted_at": j.submitted_at,
        "attempts": j.attempts,
    }


def _report(r: NodeReport) -> dict[str, Any]:
    return {
        "node_id": r.node_id,
        "site": r.site,
        "tier": r.tier,
        "cpu_free": r.cpu_free,
        "mem_free_mb": r.mem_free_mb,
        "gpu": r.gpu,
        "rtt_ms": dict(r.rtt_ms),
        "reported_at": r.reported_at,
    }


def encode(msg: Message) -> dict[str, Any]:
    """One message as a JSON-ready dict, tagged with its kind."""
    if isinstance(msg, Telemetry):
        return {"kind": "Telemetry", "report": _report(msg.report)}
    if isinstance(msg, Offer):
        return {"kind": "Offer", "job": _job(msg.job), "node_id": msg.node_id}
    return {
        "kind": "Result",
        "job_id": msg.job_id,
        "node_id": msg.node_id,
        "outcome": msg.outcome,
        "output": msg.output,
        "reason": msg.reason,
        "attempt": msg.attempt,
    }


def envelope(src: str, dst: str, msg: Message, sent_tick: int) -> dict[str, Any]:
    return {"v": WIRE_VERSION, "src": src, "dst": dst, "sent_tick": sent_tick, "msg": encode(msg)}


# ---- decode ------------------------------------------------------------------------------


def _obj(d: Any, where: str) -> dict[str, Any]:
    if not isinstance(d, dict):
        raise WireError(f"{where}: expected an object")
    return d


def _str(d: dict[str, Any], key: str) -> str:
    v = d.get(key)
    if not isinstance(v, str) or not v:
        raise WireError(f"{key}: expected a non-empty string")
    return v


def _opt_str(d: dict[str, Any], key: str) -> str | None:
    if key not in d:
        raise WireError(f"{key}: missing (send null for 'not given')")
    v = d[key]
    if v is not None and not isinstance(v, str):
        raise WireError(f"{key}: expected a string or null")
    return v


def _num(d: dict[str, Any], key: str) -> float:
    v = d.get(key)
    if isinstance(v, bool) or not isinstance(v, int | float):
        raise WireError(f"{key}: expected a number")
    return float(v)


def _int(d: dict[str, Any], key: str) -> int:
    v = d.get(key)
    if isinstance(v, bool) or not isinstance(v, int):
        raise WireError(f"{key}: expected an integer")
    return v


def _bool(d: dict[str, Any], key: str) -> bool:
    v = d.get(key)
    if not isinstance(v, bool):
        raise WireError(f"{key}: expected true or false")
    return v


def _decode_intent(d: dict[str, Any]) -> WorkflowIntent:
    tags = d.get("tags", [])
    if not isinstance(tags, list) or not all(isinstance(t, str) for t in tags):
        raise WireError("tags: expected a list of strings")
    return WorkflowIntent(
        workflow_id=_str(d, "workflow_id"),
        origin_site=_str(d, "origin_site"),
        compute=_str(d, "compute"),
        data_size_mb=_num(d, "data_size_mb"),
        privacy=_opt_str(d, "privacy"),
        latency=_str(d, "latency"),
        tags=tuple(tags),
    )


def _decode_job(d: dict[str, Any]) -> Job:
    workflow = _str(d, "workflow")
    if workflow not in CATALOG:
        raise WireError(f"workflow {workflow!r} is not one this site can run")
    return Job(
        job_id=_str(d, "job_id"),
        origin=_str(d, "origin"),
        workflow=workflow,
        intent=_decode_intent(_obj(d.get("intent"), "intent")),
        seed=_int(d, "seed"),
        submitted_at=_int(d, "submitted_at"),
        attempts=_int(d, "attempts"),
    )


def _decode_report(d: dict[str, Any]) -> NodeReport:
    rtt = _obj(d.get("rtt_ms"), "rtt_ms")
    rtt_ms: dict[str, float] = {}
    for site, ms in rtt.items():
        if isinstance(ms, bool) or not isinstance(ms, int | float):
            raise WireError("rtt_ms: expected numbers")
        rtt_ms[site] = float(ms)
    return NodeReport(
        node_id=_str(d, "node_id"),
        site=_str(d, "site"),
        tier=_str(d, "tier"),
        cpu_free=_num(d, "cpu_free"),
        mem_free_mb=_num(d, "mem_free_mb"),
        gpu=_bool(d, "gpu"),
        rtt_ms=rtt_ms,
        reported_at=_num(d, "reported_at"),
    )


def decode(raw: Any) -> Message:
    """Rebuild a message from ``encode``'s output, or raise ``WireError``."""
    d = _obj(raw, "message")
    kind = d.get("kind")
    if kind == "Telemetry":
        return Telemetry(_decode_report(_obj(d.get("report"), "report")))
    if kind == "Offer":
        return Offer(_decode_job(_obj(d.get("job"), "job")), _str(d, "node_id"))
    if kind == "Result":
        output = _obj(d.get("output", {}), "output")
        reason = d.get("reason", "")
        if not isinstance(reason, str):
            raise WireError("reason: expected a string")
        attempt = d.get("attempt")
        if not isinstance(attempt, int) or isinstance(attempt, bool) or attempt < 0:
            raise WireError("attempt: expected a whole number >= 0")
        return Result(
            _str(d, "job_id"), _str(d, "node_id"), _str(d, "outcome"), output, reason, attempt
        )
    raise WireError(f"unknown message kind {kind!r}")


def open_envelope(raw: Any, me: str, peers: frozenset[str]) -> tuple[str, Message]:
    """Check an envelope is for this site, from a known peer, in this format; then decode it."""
    d = _obj(raw, "envelope")
    if d.get("v") != WIRE_VERSION:
        raise WireError(f"wire version {d.get('v')!r}, this site speaks {WIRE_VERSION}")
    src, dst = _str(d, "src"), _str(d, "dst")
    if dst != me:
        raise WireError(f"addressed to {dst!r}, this is {me!r}")
    if src not in peers:
        raise WireError(f"{src!r} is not a known peer")
    return src, decode(d.get("msg"))
