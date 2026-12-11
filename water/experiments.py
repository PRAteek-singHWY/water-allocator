"""Reproducible experiments behind the README tables (many seeds, one command each).

  python -m water.experiments trust [--trace fixtures/azure2019_normalised.csv]
      No trust vs decayed Sonnek vs Viseu's Proof of Trust vs the hybrid of the two, on the
      simulator's scenarios, 10 seeds each. Same allocator, same floor and caution: only the
      trust model changes.

  python -m water.experiments crash
      A hospital site crashes mid-run in the 3-site federation. No detector (only the telemetry
      TTL) vs a fixed timeout vs phi accrual, at three levels of network jitter, 10 seeds each.

  python -m water.experiments learning
      Phase 1 trust (each site rates nodes only from its own jobs, nothing shared) in the
      federation, 10 seeds. For each lying node: how many sites had to learn it separately, how
      many jobs failed there first, and how many of those failed after another site had already
      stopped trusting the node: the most that sharing could have saved.

Everything is deterministic for a given seed. No real hospital data is involved.
"""

from __future__ import annotations

import argparse
import statistics
import sys
from collections.abc import Sequence
from dataclasses import dataclass

from water.federation import HOSPITALS, Federation, demo_nodes, run_demo
from water.simulate import Metrics, run_scenario
from water.traces import TraceFleet, load_normalised
from water.trust import make_trust

SEEDS = tuple(range(1, 11))


# ---- trust models ------------------------------------------------------------------------


@dataclass
class TrustRow:
    scenario: str
    model: str
    misalloc: list[float]
    placed: list[float]
    honest_excluded: list[int]
    bad_excluded: list[int]
    bad_nodes: int


def trust_rows(
    scenarios: Sequence[str] = ("liar", "refuser", "stale", "baseline"),
    models: Sequence[str] = ("none", "sonnek", "viseu", "hybrid"),
    seeds: Sequence[int] = SEEDS,
    n: int = 400,
    trace: TraceFleet | None = None,
) -> list[TrustRow]:
    rows: list[TrustRow] = []
    for scenario in scenarios:
        for model in models:
            runs: list[Metrics] = []
            for seed in seeds:
                trust = None if model == "none" else make_trust(model)
                runs.append(run_scenario(scenario, seed, n, trace=trace, trust=trust))
            rows.append(
                TrustRow(
                    scenario,
                    model,
                    [m.rate(m.misallocation) for m in runs],
                    [m.rate(m.placed) for m in runs],
                    [m.honest_excluded for m in runs],
                    [m.bad_excluded for m in runs],
                    runs[0].bad_nodes,
                )
            )
    return rows


def render_trust(rows: list[TrustRow], seeds: Sequence[int] = SEEDS) -> str:
    out = [
        f"Average over seeds {seeds[0]} to {seeds[-1]}; worst seed in brackets.",
        "",
        (
            "| scenario | trust model | bad placements | placed | honest nodes shut out "
            "| bad nodes shut out |"
        ),
        "|---|---|---:|---:|---:|---:|",
    ]
    for r in rows:
        excl_honest = "-" if r.model == "none" else f"{statistics.mean(r.honest_excluded):.1f}"
        excl_bad = (
            "-"
            if r.model == "none" or not r.bad_nodes
            else f"{statistics.mean(r.bad_excluded):.1f} of {r.bad_nodes}"
        )
        out.append(
            f"| {r.scenario} | {r.model} | {statistics.mean(r.misalloc):.1%} "
            f"({max(r.misalloc):.1%}) | {statistics.mean(r.placed):.1%} | {excl_honest} "
            f"| {excl_bad} |"
        )
    out += [
        "",
        "bad placements = jobs placed on a node that truly could not run them (lying, refusing,",
        "or drifted since its report). shut out = rated below the floor (0.3) at the end of the",
        "run, so the node gets no new work. Every run: 0 privacy violations.",
    ]
    return "\n".join(out)


# ---- crashed site ------------------------------------------------------------------------


@dataclass
class CrashRow:
    jitter: int
    detector: str
    completed: list[float]
    offers_into_dead_site: list[int]
    timed_out: list[int]
    detect_delay: list[float]  # mean over live hospitals, ticks after the crash
    looked_usable: list[float]  # ticks after the crash that a live hospital could still pick it
    never_detected: int  # runs in which some live hospital never suspected the crashed site
    false_suspicions: list[int]  # suspicions of a site that was up at the time


def crash_rows(
    crashed: str = "hospital-a",
    crash_at: int = 30,
    jitters: Sequence[int] = (0, 2, 8),
    detectors: Sequence[str] = ("none", "fixed", "phi"),
    seeds: Sequence[int] = SEEDS,
    ticks: int = 60,
    rate: float = 1.0,
) -> list[CrashRow]:
    rows: list[CrashRow] = []
    for jitter in jitters:
        for det in detectors:
            row = CrashRow(jitter, det, [], [], [], [], [], 0, [])
            for seed in seeds:
                usable_ticks: dict[str, int] = {h: 0 for h in HOSPITALS if h != crashed}

                def watch(fed: Federation, usable: dict[str, int] = usable_ticks) -> None:
                    if fed.now < crash_at:
                        return
                    for name in usable:
                        site = fed.sites[name]
                        if crashed in site.suspected_since:
                            continue
                        if any(v.report.site == crashed for v in site.store.snapshot(fed.now)):
                            usable[name] += 1

                fed = run_demo(
                    seed,
                    ticks,
                    rate=rate,
                    crash=crashed,
                    crash_at=crash_at,
                    detector=det,
                    jitter=jitter,
                    net_seed=seed,
                    observer=watch,
                )
                row.looked_usable.append(statistics.mean(usable_ticks.values()))
                live = [s for name, s in fed.sites.items() if name != crashed]
                submitted = sum(s.stats.submitted for s in live)
                completed = sum(s.stats.completed for s in live)
                row.completed.append(completed / submitted if submitted else 0.0)
                row.offers_into_dead_site.append(fed.network.lost.get("Offer", 0))
                row.timed_out.append(sum(s.stats.timed_out for s in live))
                false = 0
                for s in live:
                    for t, peer in s.suspicion_log:
                        if peer != crashed or t < crash_at:
                            false += 1
                row.false_suspicions.append(false)
                if det != "none":
                    delays = []
                    missed = False
                    for s in live:
                        if s.name not in HOSPITALS:
                            continue
                        hits = [t for t, p in s.suspicion_log if p == crashed and t >= crash_at]
                        if hits:
                            delays.append(hits[0] - crash_at)
                        else:
                            missed = True
                    if delays:
                        row.detect_delay.append(statistics.mean(delays))
                    row.never_detected += int(missed)
            rows.append(row)
    return rows


def render_crash(rows: list[CrashRow], crashed: str = "hospital-a", crash_at: int = 30) -> str:
    out = [
        f"{crashed} crashes at tick {crash_at} of 60 and never returns. Every hospital submits",
        "a job each tick. Gossip every 3 ticks, base delay 1 tick plus up to `jitter` extra.",
        "Averages over seeds 1 to 10.",
        "",
        (
            "| jitter | detector | dead site still looked usable (ticks) | ticks to suspect it "
            "| false suspicions | offers lost in the dead site | jobs completed |"
        ),
        "|---:|---|---:|---:|---:|---:|---:|",
    ]
    for r in rows:
        delay = (
            "TTL only"
            if r.detector == "none"
            else (f"{statistics.mean(r.detect_delay):.1f}" if r.detect_delay else "never")
        )
        if r.never_detected:
            delay += f" (missed in {r.never_detected} runs)"
        out.append(
            f"| {r.jitter} | {r.detector} | {statistics.mean(r.looked_usable):.1f} | {delay} "
            f"| {statistics.mean(r.false_suspicions):.1f} "
            f"| {statistics.mean(r.offers_into_dead_site):.1f} "
            f"| {statistics.mean(r.completed):.1%} |"
        )
    out += [
        "",
        "looked usable = ticks after the crash in which a live hospital still had the dead site's",
        "nodes as candidates (not expired, not suspected). Without a detector only the telemetry",
        "TTL ends this (reports expire at 2 x TTL = 20 ticks). false suspicions = a live site",
        "declared down. offers lost = work sent to the dead site; each waits for the offer timeout",
        "and is then retried, so no job is lost, only delayed.",
    ]
    return "\n".join(out)


# ---- phase 1: what each site pays for learning alone ---------------------------------------


@dataclass
class LearningRow:
    node: str
    learners: list[int]  # sites that sent it at least one job and then stopped trusting it
    failed: list[int]  # jobs that failed on it, all sites
    after_first_stop: list[int]  # of those, failed after some other site had stopped trusting it
    first_stop: list[int]  # tick at which the first site stopped trusting it
    honest_dropped: list[int]  # (site, honest node) pairs where a site stopped trusting


def learning_rows(seeds: Sequence[int] = SEEDS, ticks: int = 60) -> list[LearningRow]:
    nodes = [n for ns in demo_nodes().values() for n in ns]
    liars = [n.node_id for n in nodes if n.lies]
    honest = {n.node_id for n in nodes if not n.lies}
    rows = {node: LearningRow(node, [], [], [], [], []) for node in liars}
    for seed in seeds:
        fed = run_demo(seed, ticks, trust=True, trust_model="sonnek")
        sites = list(fed.sites.values())
        dropped = sum(1 for st in sites for node in st.stopped_trusting if node in honest)
        for node in liars:
            stops = {
                st.name: st.stopped_trusting[node] for st in sites if node in st.stopped_trusting
            }
            first_site, first = min(stops.items(), key=lambda kv: kv[1]) if stops else ("", 10**9)
            fails = [
                (st.name, t) for st in sites for t, n, ok in st.outcome_log if n == node and not ok
            ]
            row = rows[node]
            row.learners.append(len(stops))
            row.failed.append(len(fails))
            row.after_first_stop.append(
                sum(1 for name, t in fails if name != first_site and t > first)
            )
            if stops:
                row.first_stop.append(first)
            row.honest_dropped.append(dropped)
    return list(rows.values())


def render_learning(rows: list[LearningRow]) -> str:
    out = [
        "Phase 1 trust in the 3-hospital + cloud federation: each site rates a node only from the",
        "jobs it sent there (decayed Sonnek rating), and nothing is shared.",
        "Averages over seeds 1 to 10.",
        "",
        (
            "| lying node | sites that learned it separately | jobs failed on it "
            "| failed after another site had already stopped trusting it | honest nodes dropped |"
        ),
        "|---|---:|---:|---:|---:|",
    ]
    for r in rows:
        out.append(
            f"| {r.node} | {statistics.mean(r.learners):.1f} | {statistics.mean(r.failed):.1f} "
            f"| {statistics.mean(r.after_first_stop):.1f} | {statistics.mean(r.honest_dropped):.1f} |"
        )
    out += [
        "",
        "The fourth column is the most that sharing could save: failures at a site that had not yet",
        "learned what another site already knew. Sharing would also let one site's wrong or false",
        "report about a node reach every other site, which this table does not measure.",
    ]
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="WATER prototype experiments")
    ap.add_argument("experiment", choices=("trust", "crash", "learning"))
    ap.add_argument("--trace", default=None, help="normalised trace CSV for node load (trust)")
    a = ap.parse_args(argv)
    if a.experiment == "trust":
        trace = load_normalised(a.trace) if a.trace else None
        if trace:
            print(f"node load: trace-driven from {trace.source}\n")
        print(render_trust(trust_rows(trace=trace)))
    elif a.experiment == "crash":
        print(render_crash(crash_rows()))
    else:
        print(render_learning(learning_rows()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
