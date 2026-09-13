"""Hermetic tests: no network, no containers, standard library plus pytest."""

import json

import pytest

from water import (
    NodeReport,
    Placement,
    ReviewItem,
    TelemetryStore,
    WorkflowIntent,
    allocate,
    get_policy,
    validate_intent,
)
from water.decision import envelope_json
from water.policy import hard_filter
from water.simulate import run_scenario
from water.telemetry import FRESH, STALE


def _node(nid, site, tier, cpu=0.8, mem=10_000, gpu=False, rtt=None, at=0.0):
    return NodeReport(nid, site, tier, cpu, mem, gpu, rtt or {"a": 5.0, "b": 80.0}, reported_at=at)


def _intent(**kw):
    base = {
        "workflow_id": "wf-1",
        "origin_site": "a",
        "compute": "cpu-light",
        "data_size_mb": 100,
        "privacy": "any",
        "latency": "batch",
    }
    base.update(kw)
    return WorkflowIntent(**base)


# ---- intents -----------------------------------------------------------------


def test_validate_flags_missing_privacy_not_as_any():
    assert "privacy label missing" in validate_intent(_intent(privacy=None))
    assert validate_intent(_intent()) == []


def test_validate_rejects_unknown_classes():
    probs = validate_intent(_intent(latency="asap", compute="quantum"))
    assert len(probs) == 2


# ---- telemetry freshness -----------------------------------------------------


def test_freshness_transitions_fresh_stale_expired():
    store = TelemetryStore(ttl_s=30)
    store.put(_node("n1", "a", "edge", at=0.0))
    assert store.snapshot(now=10)[0].freshness == FRESH
    assert store.snapshot(now=45)[0].freshness == STALE
    assert store.snapshot(now=61) == []  # expired: gone, not silently used


def test_store_keeps_newest_report_only():
    store = TelemetryStore(ttl_s=30)
    store.put(_node("n1", "a", "edge", cpu=0.1, at=5.0))
    store.put(_node("n1", "a", "edge", cpu=0.9, at=3.0))  # older, must not overwrite
    assert store.snapshot(now=6)[0].report.cpu_free == 0.1


# ---- hard constraints --------------------------------------------------------


def test_strict_local_removes_every_other_site_before_scoring():
    store = TelemetryStore(30)
    for n in (
        _node("a1", "a", "edge"),
        _node("b1", "b", "edge"),
        _node("c1", "cloud", "cloud", gpu=True),
    ):
        store.put(n)
    keep, out = hard_filter(_intent(privacy="strict-local"), store.snapshot(0))
    assert [v.node_id for v in keep] == ["a1"]
    assert {r.node_id for r in out} == {"b1", "c1"}
    assert all("strict-local" in r.reason for r in out)


def test_edge_only_and_gpu_and_memory_constraints():
    store = TelemetryStore(30)
    store.put(_node("edge-nogpu", "a", "edge", gpu=False))
    store.put(_node("cloud-gpu", "cloud", "cloud", gpu=True))
    store.put(_node("edge-small", "a", "edge", gpu=True, mem=10))
    keep, _ = hard_filter(
        _intent(privacy="edge-only", compute="gpu", data_size_mb=100), store.snapshot(0)
    )
    assert keep == []  # only gpu edge node is too small; cloud is forbidden


# ---- decisions ---------------------------------------------------------------


def test_unlabelled_intent_goes_to_review_never_placed():
    store = TelemetryStore(30)
    store.put(_node("a1", "a", "edge"))
    d = allocate(_intent(privacy=None), store, get_policy("weighted"), now=0)
    assert isinstance(d, ReviewItem)
    assert d.reason_code == "INVALID_OR_UNLABELLED_INTENT"
    assert d.audit["outcome"] == "review"


def test_no_eligible_node_goes_to_review():
    store = TelemetryStore(30)
    store.put(_node("b1", "b", "edge"))
    d = allocate(_intent(privacy="strict-local"), store, get_policy("weighted"), now=0)
    assert isinstance(d, ReviewItem) and d.reason_code == "NO_ELIGIBLE_NODE"
    assert d.audit["rejected"][0]["node_id"] == "b1"


def test_clear_winner_is_placed_with_confidence_and_clean_flag():
    store = TelemetryStore(30)
    store.put(_node("a1", "a", "edge", cpu=0.95, rtt={"a": 2.0}))
    store.put(_node("b1", "b", "edge", cpu=0.05, rtt={"a": 300.0}))
    d = allocate(_intent(latency="interactive"), store, get_policy("weighted"), now=0)
    assert isinstance(d, Placement)
    assert d.node_id == "a1" and d.confidence >= 0.6 and d.degraded is False
    assert d.audit["ranked"][0]["node_id"] == "a1"


def test_stale_winner_is_placed_but_declared_degraded():
    store = TelemetryStore(30)
    store.put(_node("a1", "a", "edge", cpu=0.99, rtt={"a": 1.0}, at=0.0))
    d = allocate(_intent(latency="interactive"), store, get_policy("weighted"), now=40.0, tau=0.3)
    assert isinstance(d, Placement)
    assert d.degraded is True and any("stale" in r for r in d.degraded_reasons)


def test_low_confidence_tie_goes_to_review_with_candidates():
    store = TelemetryStore(30)
    store.put(_node("a1", "a", "edge", cpu=0.5, rtt={"a": 20.0}))
    store.put(_node("a2", "a", "edge", cpu=0.5, rtt={"a": 20.0}))
    d = allocate(_intent(), store, get_policy("weighted"), now=0, tau=0.9)
    assert isinstance(d, ReviewItem) and d.reason_code == "LOW_CONFIDENCE"
    assert {c.node_id for c in d.candidates} == {"a1", "a2"}


def test_envelope_is_json_and_carries_inputs():
    store = TelemetryStore(30)
    store.put(_node("a1", "a", "edge"))
    d = allocate(_intent(), store, get_policy("weighted"), now=0, tau=0.0)
    env = json.loads(envelope_json(d))
    assert env["audit"]["intent"]["workflow_id"] == "wf-1"
    assert env["audit"]["policy"] == "weighted" and "ranked" in env["audit"]


def test_policy_registry_and_env_override(monkeypatch):
    assert get_policy("latency-first").name == "latency-first"
    monkeypatch.setenv("WATER_POLICY", "latency-first")
    assert get_policy().name == "latency-first"
    with pytest.raises(ValueError):
        get_policy("nope")


# ---- harness invariants ------------------------------------------------------


@pytest.mark.parametrize("scenario", ["baseline", "stale", "liar", "unlabelled"])
def test_privacy_is_never_violated_when_labelled(scenario):
    m = run_scenario(scenario, seed=3, n_intents=200)
    assert m.n == 200
    assert m.privacy_violation == 0


def test_unlabelled_scenario_routes_unlabelled_to_review():
    m = run_scenario("unlabelled", seed=4, n_intents=200)
    assert m.review_reasons.get("INVALID_OR_UNLABELLED_INTENT", 0) > 0


def test_stale_scenario_declares_degradation():
    m = run_scenario("stale", seed=5, n_intents=300)
    assert m.degraded > 0


def test_harness_is_deterministic():
    a = run_scenario("liar", seed=7, n_intents=150)
    b = run_scenario("liar", seed=7, n_intents=150)
    assert vars(a) == vars(b)
