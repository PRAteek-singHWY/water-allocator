"""Viseu's Proof of Trust baseline, the hybrid model, the refusing-node scenario, and
crashed-site detection."""

from __future__ import annotations

import math

import pytest

from water import NodeReport, Placement, TelemetryStore, WorkflowIntent, allocate, get_policy
from water.failure import FixedTimeout, PhiAccrual, make_detector
from water.federation import run_demo
from water.simulate import run_scenario
from water.trust import NEUTRAL, TRUST_MODELS, HybridTrust, TrustLedger, ViseuPoT, make_trust

# ---- Viseu's Proof of Trust ----------------------------------------------------------------


def test_viseu_starts_neutral_rewards_slowly_and_penalises_hard() -> None:
    pot = ViseuPoT()
    pot.heartbeat("n", 0.0)
    assert pot.rating("n", 0.0) == pytest.approx(NEUTRAL)  # reputation 0.5, stake 1
    pot.observe("n", ok=True, now=0.0)
    assert pot.reputation("n") == pytest.approx(0.6)
    pot.observe("n", ok=False, now=0.0)
    assert pot.reputation("n") == pytest.approx(0.1)  # 0.6 - 0.5
    pot.observe("n", ok=False, now=0.0)
    assert pot.reputation("n") == pytest.approx(0.1)  # never below the minimum


def test_viseu_reputation_is_capped_and_rating_fits_zero_to_one() -> None:
    pot = ViseuPoT()
    for _ in range(200):
        pot.observe("n", ok=True, now=0.0)
    assert pot.reputation("n") == pytest.approx(10.0)
    assert pot.rating("n", 0.0) == 1.0


def test_viseu_trust_fades_with_heartbeat_age() -> None:
    pot = ViseuPoT()
    pot.heartbeat("n", 0.0)
    assert pot.rating("n", 10_000.0) == pytest.approx(0.5 * math.exp(-0.0001 * 10_000))
    pot.heartbeat("n", 10_000.0)
    assert pot.rating("n", 10_000.0) == pytest.approx(0.5)


def test_one_failure_shuts_a_node_out_under_viseu_but_not_under_sonnek() -> None:
    pot, led = ViseuPoT(), TrustLedger()
    for model in (pot, led):
        model.observe("n", ok=False, now=0.0)
    assert pot.rating("n", 0.0) < pot.floor
    assert led.rating("n", 0.0) >= led.floor


def test_make_trust_knows_every_model() -> None:
    assert isinstance(make_trust("sonnek"), TrustLedger)
    assert isinstance(make_trust("viseu"), ViseuPoT)
    assert isinstance(make_trust("hybrid"), HybridTrust)
    with pytest.raises(ValueError):
        make_trust("nope")


# ---- hybrid: Viseu's penalty, the ledger's decay -------------------------------------------


def test_hybrid_shuts_out_an_unknown_node_that_fails_once_like_viseu() -> None:
    hyb = HybridTrust()
    hyb.observe("n", ok=False, now=0.0)
    assert hyb.rating("n", 0.0) == pytest.approx(1 / 5)  # (0 + 1) / (0 + 3 * 1 + 2)
    assert hyb.rating("n", 0.0) < hyb.floor


def test_hybrid_lets_a_node_with_a_good_record_survive_one_failure() -> None:
    hyb = HybridTrust()
    for _ in range(3):
        hyb.observe("n", ok=True, now=0.0)
    hyb.observe("n", ok=False, now=0.0)
    assert hyb.rating("n", 0.0) == pytest.approx(4 / 8)  # (3 + 1) / (3 + 3 * 1 + 2)
    assert hyb.rating("n", 0.0) >= hyb.floor
    hyb.observe("n", ok=False, now=0.0)  # a second failure is not bad luck any more
    assert hyb.rating("n", 0.0) == pytest.approx(4 / 11)
    hyb.observe("n", ok=False, now=0.0)
    assert hyb.rating("n", 0.0) < hyb.floor


def test_hybrid_decay_lets_a_shut_out_node_back_in() -> None:
    hyb = HybridTrust(half_life_s=60.0)
    hyb.observe("n", ok=False, now=0.0)
    assert hyb.rating("n", 0.0) < hyb.floor
    assert hyb.rating("n", 60.0) == pytest.approx(1 / 3.5)  # failure now counts half
    assert hyb.rating("n", 120.0) >= hyb.floor  # and a quarter: tried again
    assert hyb.rating("n", 6000.0) == pytest.approx(NEUTRAL, abs=1e-6)


def test_hybrid_with_weight_one_is_exactly_the_sonnek_ledger() -> None:
    hyb, led = HybridTrust(failure_weight=1.0, half_life_s=90.0), TrustLedger(half_life_s=90.0)
    outcomes = [True, True, False, True, False, False, True, True, True, False]
    for i, ok in enumerate(outcomes):
        t = 17.0 * i
        hyb.observe("n", ok=ok, now=t)
        led.observe("n", ok=ok, now=t)
        assert hyb.rating("n", t + 5.0) == pytest.approx(led.rating("n", t + 5.0))


def test_hybrid_rejects_bad_settings() -> None:
    with pytest.raises(ValueError):
        HybridTrust(failure_weight=0.5)
    with pytest.raises(ValueError):
        HybridTrust(half_life_s=0.0)
    with pytest.raises(ValueError):
        HybridTrust(floor=0.6, caution=0.5)
    assert HybridTrust().describe()["model"] == "hybrid"


@pytest.mark.parametrize("model", TRUST_MODELS)
def test_every_model_cuts_bad_placements_and_never_touches_privacy(model: str) -> None:
    for scenario in ("liar", "refuser"):
        without = run_scenario(scenario, seed=1, n_intents=300)
        with_trust = run_scenario(scenario, seed=1, n_intents=300, trust=make_trust(model))
        assert with_trust.misallocation < without.misallocation
        assert with_trust.privacy_violation == 0


def test_refuser_nodes_report_the_truth_but_still_fail() -> None:
    m = run_scenario("refuser", seed=3, n_intents=300)
    assert m.bad_nodes > 0
    assert m.misallocation > 0  # no capacity check can see it; only outcomes can


# ---- failure detectors ---------------------------------------------------------------------


def test_fixed_timeout_suspects_only_after_the_timeout() -> None:
    d = FixedTimeout(timeout=9)
    d.heartbeat("p", 0)
    assert not d.suspected("p", 9)
    assert d.suspected("p", 10)
    assert not d.suspected("never-heard", 100)


def test_phi_accrual_stays_calm_while_regular_and_suspects_a_long_silence() -> None:
    d = PhiAccrual()
    for t in range(0, 31, 3):
        d.heartbeat("p", t)
    assert not d.suspected("p", 31)
    assert not d.suspected("p", 33)
    assert d.suspected("p", 40)
    assert d.phi("p", 40) > d.phi("p", 33)


def test_phi_accrual_gives_an_irregular_peer_a_wider_margin() -> None:
    regular, irregular = PhiAccrual(), PhiAccrual()
    t = 0.0
    for gap in [3.0] * 20:
        t += gap
        regular.heartbeat("p", t)
    t2 = 0.0
    for gap in [1.0, 6.0] * 10:
        t2 += gap
        irregular.heartbeat("p", t2)
    assert regular.phi("p", t + 7) > irregular.phi("p", t2 + 7)


def test_make_detector() -> None:
    assert make_detector("none") is None
    assert isinstance(make_detector("fixed"), FixedTimeout)
    assert isinstance(make_detector("phi"), PhiAccrual)


# ---- allocation and the federation with a crashed site ---------------------------------------


def test_suspected_sites_are_excluded_like_a_hard_constraint() -> None:
    store = TelemetryStore(ttl_s=30)
    store.put(NodeReport("a1", "a", "edge", 0.9, 10_000, False, {"a": 5.0}))
    store.put(NodeReport("b1", "b", "edge", 0.9, 10_000, False, {"a": 5.0}))
    intent = WorkflowIntent("wf", "a", "cpu-light", 100, "any", "batch")
    d = allocate(
        intent, store, get_policy("weighted"), now=0, tau=0.0, exclude_sites=frozenset({"a"})
    )
    assert isinstance(d, Placement) and d.node_id == "b1"
    assert any("suspected down" in r["reason"] for r in d.audit["rejected"])


@pytest.mark.parametrize("detector", ["fixed", "phi"])
def test_live_hospitals_suspect_the_crashed_site_and_nothing_else(detector: str) -> None:
    fed = run_demo(1, 60, rate=1.0, crash="hospital-a", crash_at=30, detector=detector)
    for name in ("hospital-b", "clinic-c"):
        site = fed.sites[name]
        assert "hospital-a" in site.suspected_since
        assert all(peer == "hospital-a" and t >= 30 for t, peer in site.suspicion_log)


def test_a_crash_is_not_a_lie_timeouts_do_not_lower_trust() -> None:
    fed = run_demo(1, 60, rate=1.0, crash="hospital-a", crash_at=30, detector="none")
    for name in ("hospital-b", "clinic-c", "cloud"):
        trust = fed.sites[name].trust
        assert trust is not None
        for node in ("a-edge-1", "a-edge-2"):
            assert trust.rating(node, float(fed.now)) >= trust.floor


def test_no_crash_and_no_detector_behaves_exactly_as_before() -> None:
    a = run_demo(4, 40)
    b = run_demo(4, 40, detector="none")
    assert [vars(s.stats) for s in a.sites.values()] == [vars(s.stats) for s in b.sites.values()]
