"""The decentralized demo: sites decide alone, talk only by message, and keep strict-local home."""

from __future__ import annotations

from dataclasses import replace

from water.demo import main, summarise
from water.federation import (
    BUSY,
    FAILED,
    LIAR,
    OK,
    REFUSED,
    STARTED,
    Job,
    Network,
    Node,
    Offer,
    Result,
    Site,
    build_federation,
    run_demo,
)
from water.intents import WorkflowIntent
from water.policy import get_policy
from water.trust import make_trust
from water.workflows import CATALOG, cohort_stats, risk_scoring, scan_segmentation


def _job(origin: str, wf: str, privacy: str | None = "default") -> Job:
    spec = CATALOG[wf]
    label = spec.privacy if privacy == "default" else privacy
    intent = WorkflowIntent(f"{origin}/{wf}", origin, spec.compute, spec.data_size_mb, label)
    return Job(intent.workflow_id, origin, wf, intent, seed=7, submitted_at=0)


def test_workflows_really_run_and_are_reproducible() -> None:
    assert risk_scoring(3) == risk_scoring(3)
    seg = scan_segmentation(3)
    assert abs(seg["region_px"] - seg["expected_px"]) < 0.25 * seg["expected_px"]
    stats = cohort_stats(3)
    assert stats["oncology"]["mean_days"] > stats["general"]["mean_days"]


def test_a_site_knows_peers_only_through_telemetry_messages() -> None:
    fed = build_federation()
    fed.step()  # t=1: each site has reported to itself, gossip goes out every 3 ticks
    a = fed.sites["hospital-a"]
    assert {v.report.site for v in a.store.snapshot(1.0)} == {"hospital-a"}
    for _ in range(3):
        fed.step()  # t=3 gossip sent, delivered at t=4
    assert {v.report.site for v in a.store.snapshot(4.0)} == {
        "hospital-a",
        "hospital-b",
        "clinic-c",
        "cloud",
    }


def test_owner_refuses_a_strict_local_job_from_another_site() -> None:
    net = Network(delay=0)
    node = Node("b-1", "hospital-b", "edge", 8_000, False, {})
    b = Site("hospital-b", [node], ["hospital-a"], net, get_policy("weighted"))
    b.receive("hospital-a", Offer(_job("hospital-a", "risk-scoring"), "b-1"), now=1)
    assert b.stats.refused_offers == 1
    assert node.running == []
    ((_, _, _, dst, msg),) = net._queue
    assert dst == "hospital-a" and isinstance(msg, Result) and msg.outcome == REFUSED


def test_lying_node_accepts_then_fails_honest_full_node_says_busy() -> None:
    job = _job("x", "cohort-stats")
    liar = Node("l", "x", "edge", 16_000, False, {}, background_mem_mb=15_900, lies=True)
    full = Node("h", "x", "edge", 16_000, False, {}, background_mem_mb=15_900)
    roomy = Node("r", "x", "edge", 16_000, False, {})
    assert liar.report(0).mem_free_mb > 10_000  # what it claims
    assert liar.admit(job, 0) == FAILED
    assert full.admit(job, 0) == BUSY
    assert roomy.admit(job, 0) == STARTED


def test_strict_local_never_runs_off_site_and_data_never_moves() -> None:
    for seed in range(1, 6):
        for trust in (False, True):
            fed = run_demo(seed, 40, trust=trust)
            s = summarise(fed)
            assert s["strict_local_jobs_run_off_site"] == 0
            assert "strict-local" not in fed.network.data_mb_moved
            assert all(v["refused_offers"] == 0 for v in s["sites"].values())


def test_every_job_is_accounted_for() -> None:
    fed = run_demo(2, 40)
    for site in fed.sites.values():
        st = site.stats
        assert st.submitted == st.completed + sum(st.review.values()) + len(site.in_flight) + len(
            site.queue
        )


def test_unlabelled_job_goes_to_a_human() -> None:
    s = summarise(run_demo(1, 10))
    assert s["sites"]["hospital-a"]["review_reasons"].get("INVALID_OR_UNLABELLED_INTENT") == 1


def test_trust_cuts_wasted_attempts_on_the_liar_across_seeds() -> None:
    without = with_ = 0
    for seed in range(1, 6):
        without += summarise(run_demo(seed, 60, trust=False))["total"]["failed_claims"]
        s = summarise(run_demo(seed, 60, trust=True))
        with_ += s["total"]["failed_claims"]
        assert s["sites"]["hospital-b"]["trust_in_liar"] < 0.5
    assert with_ * 5 < without


def test_same_seed_same_result() -> None:
    assert summarise(run_demo(4, 30)) == summarise(run_demo(4, 30))


def test_cli_runs(capsys: object) -> None:
    assert main(["--ticks", "10"]) == 0
    assert LIAR in capsys.readouterr().out  # type: ignore[attr-defined]


def _waiting_on_attempt_2() -> tuple[Site, Job]:
    """hospital-a gave up on attempt 1 of a job (no answer in time) and attempt 2 is out."""
    a = Site("hospital-a", [], ["hospital-b"], Network(delay=0), get_policy("weighted"))
    a.trust = make_trust("sonnek")
    job = replace(_job("hospital-a", "risk-scoring", "edge-only"), attempts=2)
    a.in_flight[job.job_id] = job
    a.offered_at[job.job_id] = 5
    return a, job


def test_a_late_failure_is_not_taken_for_the_attempt_in_flight() -> None:
    a, job = _waiting_on_attempt_2()
    a.receive("hospital-b", Result(job.job_id, "b-edge-2", FAILED, attempt=1), now=9)
    assert job.job_id in a.in_flight and a.offered_at[job.job_id] == 5  # attempt 2 still out
    assert a.stats.failed == 0 and a.stats.late_answers == 1
    assert a.trust is not None and a.trust.rating("b-edge-2", 9.0) < 0.5  # still evidence
    a.receive("hospital-b", Result(job.job_id, "b-edge-1", OK, {"n": 1}, attempt=2), now=10)
    assert a.stats.completed == 1 and job.job_id not in a.in_flight


def test_a_late_success_finishes_the_job_and_the_retry_is_not_counted_again() -> None:
    a, job = _waiting_on_attempt_2()
    a.receive("hospital-b", Result(job.job_id, "b-edge-2", OK, {"n": 1}, attempt=1), now=9)
    assert a.stats.completed == 1 and job.job_id not in a.in_flight
    assert job.job_id not in a.offered_at  # attempt 2 will not be retried again
    a.receive("hospital-b", Result(job.job_id, "b-edge-1", OK, {"n": 1}, attempt=2), now=11)
    assert a.stats.completed == 1 and a.stats.late_answers == 2
    assert any("late answer" in e and "finishes the job" in e for e in a.events)


def test_phase_one_trust_is_local_and_its_cost_is_measured() -> None:
    from water.experiments import learning_rows

    fed = run_demo(1, 60, trust=True, trust_model="sonnek")
    liar_fails = {
        name: [t for t, n, ok in st.outcome_log if n == LIAR and not ok]
        for name, st in fed.sites.items()
    }
    # each site learns only from its own jobs: a site that stopped trusting the liar saw it fail
    for name, st in fed.sites.items():
        if LIAR in st.stopped_trusting:
            assert liar_fails[name] and st.stopped_trusting[LIAR] in liar_fails[name]
    (row,) = learning_rows(seeds=(1, 2, 3))
    assert row.node == LIAR
    assert all(a <= f for a, f in zip(row.after_first_stop, row.failed, strict=True))
    assert row.honest_dropped == [0, 0, 0]
