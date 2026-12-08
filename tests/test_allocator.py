"""Hermetic tests: no network, no containers, standard library plus pytest."""

import json
from pathlib import Path
from typing import Any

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
from water.trust import NEUTRAL, TrustLedger


def _node(
    nid: str,
    site: str,
    tier: str,
    cpu: float = 0.8,
    mem: float = 10_000,
    gpu: bool = False,
    rtt: dict[str, float] | None = None,
    at: float = 0.0,
) -> NodeReport:
    return NodeReport(nid, site, tier, cpu, mem, gpu, rtt or {"a": 5.0, "b": 80.0}, reported_at=at)


def _intent(**kw: Any) -> WorkflowIntent:
    base: dict[str, Any] = {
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


def test_validate_flags_missing_privacy_not_as_any() -> None:
    assert "privacy label missing" in validate_intent(_intent(privacy=None))
    assert validate_intent(_intent()) == []


def test_validate_rejects_unknown_classes() -> None:
    probs = validate_intent(_intent(latency="asap", compute="quantum"))
    assert len(probs) == 2


# ---- telemetry freshness -----------------------------------------------------


def test_freshness_transitions_fresh_stale_expired() -> None:
    store = TelemetryStore(ttl_s=30)
    store.put(_node("n1", "a", "edge", at=0.0))
    assert store.snapshot(now=10)[0].freshness == FRESH
    assert store.snapshot(now=45)[0].freshness == STALE
    assert store.snapshot(now=61) == []  # expired: gone, not silently used


def test_store_keeps_newest_report_only() -> None:
    store = TelemetryStore(ttl_s=30)
    store.put(_node("n1", "a", "edge", cpu=0.1, at=5.0))
    store.put(_node("n1", "a", "edge", cpu=0.9, at=3.0))  # older, must not overwrite
    assert store.snapshot(now=6)[0].report.cpu_free == 0.1


# ---- hard constraints --------------------------------------------------------


def test_strict_local_removes_every_other_site_before_scoring() -> None:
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


def test_edge_only_and_gpu_and_memory_constraints() -> None:
    store = TelemetryStore(30)
    store.put(_node("edge-nogpu", "a", "edge", gpu=False))
    store.put(_node("cloud-gpu", "cloud", "cloud", gpu=True))
    store.put(_node("edge-small", "a", "edge", gpu=True, mem=10))
    keep, _ = hard_filter(
        _intent(privacy="edge-only", compute="gpu", data_size_mb=100), store.snapshot(0)
    )
    assert keep == []  # only gpu edge node is too small; cloud is forbidden


# ---- decisions ---------------------------------------------------------------


def test_unlabelled_intent_goes_to_review_never_placed() -> None:
    store = TelemetryStore(30)
    store.put(_node("a1", "a", "edge"))
    d = allocate(_intent(privacy=None), store, get_policy("weighted"), now=0)
    assert isinstance(d, ReviewItem)
    assert d.reason_code == "INVALID_OR_UNLABELLED_INTENT"
    assert d.audit["outcome"] == "review"


def test_no_eligible_node_goes_to_review() -> None:
    store = TelemetryStore(30)
    store.put(_node("b1", "b", "edge"))
    d = allocate(_intent(privacy="strict-local"), store, get_policy("weighted"), now=0)
    assert isinstance(d, ReviewItem) and d.reason_code == "NO_ELIGIBLE_NODE"
    assert d.audit["rejected"][0]["node_id"] == "b1"


def test_clear_winner_is_placed_with_confidence_and_clean_flag() -> None:
    store = TelemetryStore(30)
    store.put(_node("a1", "a", "edge", cpu=0.95, rtt={"a": 2.0}))
    store.put(_node("b1", "b", "edge", cpu=0.05, rtt={"a": 300.0}))
    d = allocate(_intent(latency="interactive"), store, get_policy("weighted"), now=0)
    assert isinstance(d, Placement)
    assert d.node_id == "a1" and d.confidence >= 0.6 and d.degraded is False
    assert d.audit["ranked"][0]["node_id"] == "a1"


def test_stale_winner_is_placed_but_declared_degraded() -> None:
    store = TelemetryStore(30)
    store.put(_node("a1", "a", "edge", cpu=0.99, rtt={"a": 1.0}, at=0.0))
    d = allocate(_intent(latency="interactive"), store, get_policy("weighted"), now=40.0, tau=0.3)
    assert isinstance(d, Placement)
    assert d.degraded is True and any("stale" in r for r in d.degraded_reasons)


def test_low_confidence_tie_goes_to_review_with_candidates() -> None:
    store = TelemetryStore(30)
    store.put(_node("a1", "a", "edge", cpu=0.5, rtt={"a": 20.0}))
    store.put(_node("a2", "a", "edge", cpu=0.5, rtt={"a": 20.0}))
    d = allocate(_intent(), store, get_policy("weighted"), now=0, tau=0.9)
    assert isinstance(d, ReviewItem) and d.reason_code == "LOW_CONFIDENCE"
    assert {c.node_id for c in d.candidates} == {"a1", "a2"}


def test_envelope_is_json_and_carries_inputs() -> None:
    store = TelemetryStore(30)
    store.put(_node("a1", "a", "edge"))
    d = allocate(_intent(), store, get_policy("weighted"), now=0, tau=0.0)
    env = json.loads(envelope_json(d))
    assert env["audit"]["intent"]["workflow_id"] == "wf-1"
    assert env["audit"]["policy"] == "weighted" and "ranked" in env["audit"]


def test_policy_registry_and_env_override(monkeypatch: pytest.MonkeyPatch) -> None:
    assert get_policy("latency-first").name == "latency-first"
    monkeypatch.setenv("WATER_POLICY", "latency-first")
    assert get_policy().name == "latency-first"
    with pytest.raises(ValueError):
        get_policy("nope")


# ---- harness invariants ------------------------------------------------------


@pytest.mark.parametrize("scenario", ["baseline", "stale", "liar", "unlabelled"])
def test_privacy_is_never_violated_when_labelled(scenario: str) -> None:
    m = run_scenario(scenario, seed=3, n_intents=200)
    assert m.n == 200
    assert m.privacy_violation == 0


def test_unlabelled_scenario_routes_unlabelled_to_review() -> None:
    m = run_scenario("unlabelled", seed=4, n_intents=200)
    assert m.review_reasons.get("INVALID_OR_UNLABELLED_INTENT", 0) > 0


def test_stale_scenario_declares_degradation() -> None:
    m = run_scenario("stale", seed=5, n_intents=300)
    assert m.degraded > 0


def test_silent_misallocation_counts_only_failures_nobody_flagged() -> None:
    for scenario in ("baseline", "stale", "liar", "refuser", "unlabelled"):
        m = run_scenario(scenario, seed=1, n_intents=200)
        assert m.silent_misallocation <= m.misallocation
    liar = run_scenario("liar", seed=1, n_intents=200)
    assert liar.misallocation > 0
    assert liar.silent_misallocation == liar.misallocation  # fresh lies are never flagged


def test_harness_is_deterministic() -> None:
    a = run_scenario("liar", seed=7, n_intents=150)
    b = run_scenario("liar", seed=7, n_intents=150)
    assert vars(a) == vars(b)


# ---- trace-driven load -------------------------------------------------------


def _write_trace(tmp_path: Path, n_machines: int = 4, steps: int = 6) -> Path:
    import csv

    p = tmp_path / "trace.csv"
    with p.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["machine_id", "t_s", "cpu_util", "mem_util"])
        for m in range(n_machines):
            for k in range(steps):
                w.writerow([f"m{m}", k * 600, (0.1 * (m + 1) + 0.05 * k) % 1.0, 0.5])
    return p


def test_trace_loads_and_wraps(tmp_path: Path) -> None:
    from water.traces import load_normalised

    fleet = load_normalised(_write_trace(tmp_path))
    assert fleet.machine_ids == ["m0", "m1", "m2", "m3"]
    cpu_free, mem_free = fleet.free("m0", 0)
    assert cpu_free == pytest.approx(0.9) and mem_free == pytest.approx(0.5)
    # time beyond the series wraps instead of failing
    assert fleet.free("m0", 10_000_000)[0] <= 1.0


def test_trace_rejects_missing_columns(tmp_path: Path) -> None:
    from water.traces import load_normalised

    p = tmp_path / "bad.csv"
    p.write_text("machine_id,t_s\nm0,0\n")
    with pytest.raises(ValueError, match="missing columns"):
        load_normalised(p)


def test_scenarios_run_on_trace_and_keep_privacy_invariant(tmp_path: Path) -> None:
    from water.traces import load_normalised

    trace = load_normalised(_write_trace(tmp_path))
    for scenario in ("baseline", "stale", "liar", "unlabelled"):
        m = run_scenario(scenario, seed=11, n_intents=120, trace=trace)
        assert m.n == 120 and m.privacy_violation == 0


def test_normalise_alibaba_scales_percent(tmp_path: Path) -> None:
    from water.traces import load_normalised, normalise_alibaba2018

    raw = tmp_path / "raw.csv"
    raw.write_text(
        "machine_id,time_stamp,cpu_util_percent,mem_util_percent\nm_1,0,40,60\nm_1,10,,60\nm_2,0,90,10\n"
    )
    out = tmp_path / "norm.csv"
    assert normalise_alibaba2018(raw, out) == 2  # blank cpu row skipped
    fleet = load_normalised(out)
    assert fleet.free("m_1", 0) == pytest.approx((0.6, 0.4))


# ---- earned trust --------------------------------------------------------------


def test_unknown_node_starts_neutral_and_failures_lower_it() -> None:
    t = TrustLedger()
    assert t.rating("n1", now=0) == NEUTRAL
    t.observe("n1", ok=False, now=0)
    assert t.rating("n1", now=0) == pytest.approx(1 / 3)
    t.observe("n1", ok=True, now=0)
    t.observe("n1", ok=True, now=0)
    assert t.rating("n1", now=0) == pytest.approx(3 / 5)


def test_old_outcomes_fade_back_towards_neutral() -> None:
    t = TrustLedger(half_life_s=100)
    for _ in range(4):
        t.observe("n1", ok=False, now=0)
    low = t.rating("n1", now=0)
    later = t.rating("n1", now=1_000)  # ten half-lives later
    assert low < t.floor < later
    assert later == pytest.approx(NEUTRAL, abs=0.01)
    assert t.evidence("n1", now=100) == pytest.approx(2.0)


def test_ledger_rejects_bad_settings() -> None:
    with pytest.raises(ValueError):
        TrustLedger(half_life_s=0)
    with pytest.raises(ValueError):
        TrustLedger(floor=0.6, caution=0.5)


def _two_node_store() -> TelemetryStore:
    store = TelemetryStore(ttl_s=30)
    store.put(_node("good", "a", "edge", cpu=0.8, at=0.0))
    store.put(_node("bad", "a", "edge", cpu=0.9, at=0.0))
    return store


def test_distrusted_node_gets_no_new_work_and_is_audited() -> None:
    t = TrustLedger()
    for _ in range(3):
        t.observe("bad", ok=False, now=0)
    d = allocate(_intent(), _two_node_store(), get_policy("weighted"), now=1, tau=0.1, trust=t)
    assert isinstance(d, Placement) and d.node_id == "good"
    assert any("trust:" in r["reason"] for r in d.audit["rejected"] if r["node_id"] == "bad")


def test_low_but_not_excluded_trust_is_declared_degraded() -> None:
    t = TrustLedger()
    t.observe("bad", ok=False, now=0)  # rating 1/3: above the floor, below caution
    store = TelemetryStore(ttl_s=30)
    store.put(_node("bad", "a", "edge", at=0.0))
    d = allocate(_intent(), store, get_policy("weighted"), now=1, tau=0.1, trust=t)
    assert isinstance(d, Placement) and d.degraded
    assert any("earned trust" in r for r in d.degraded_reasons)


def test_without_a_ledger_the_decision_is_unchanged() -> None:
    store = _two_node_store()
    a = allocate(_intent(), store, get_policy("weighted"), now=1, tau=0.1)
    b = allocate(_intent(), store, get_policy("weighted"), now=1, tau=0.1, trust=TrustLedger())
    assert isinstance(a, Placement) and isinstance(b, Placement)
    assert a.node_id == b.node_id and not b.degraded


def test_earned_trust_cuts_liar_misallocation_without_touching_privacy() -> None:
    plain = run_scenario("liar", seed=7, n_intents=300)
    trusted = run_scenario("liar", seed=7, n_intents=300, trust=TrustLedger())
    assert trusted.privacy_violation == 0
    assert trusted.misallocation < plain.misallocation / 3
    assert trusted.strict_local_misallocation <= plain.strict_local_misallocation
