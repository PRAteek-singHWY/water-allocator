"""One command: three hospital sites and a cloud region place and run real workflows, with no
coordinator, once without earned trust and once with it.

Run:  python -m water.demo [--seed 1] [--ticks 60] [--rate 0.8] [--json]
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from water.federation import CLOUD, LIAR, Federation, run_demo


def summarise(fed: Federation) -> dict[str, Any]:
    sites: dict[str, Any] = {}
    for s in fed.sites.values():
        st = s.stats
        sites[s.name] = {
            "submitted": st.submitted,
            "ran_at_home": st.placed_local,
            "sent_to_peers": st.placed_remote,
            "hosted_for_peers": st.hosted_for_peers,
            "completed": st.completed,
            "failed_claims": st.failed,
            "busy": st.busy,
            "review": sum(st.review.values()),
            "review_reasons": dict(sorted(st.review.items())),
            "refused_offers": st.refused_offers,
            "sent_to_liar": s.sent_to.get(LIAR, 0),
            "trust_in_liar": round(s.trust.rating(LIAR, float(fed.now)), 2) if s.trust else None,
            "unfinished": len(s.in_flight) + len(s.queue),
        }
    strict_local_off_site = sum(
        1
        for s in fed.sites.values()
        for r in s.runs
        if r.privacy == "strict-local" and r.origin != s.name
    )
    total = {
        k: sum(v[k] for v in sites.values())
        for k in ("submitted", "completed", "failed_claims", "busy", "review", "sent_to_peers")
    }
    return {
        "ticks": fed.now,
        "sites": sites,
        "total": total,
        "strict_local_jobs_run_off_site": strict_local_off_site,
        "messages": dict(sorted(fed.network.sent.items())),
        "data_mb_sent_between_sites": {
            k: round(v) for k, v in sorted(fed.network.data_mb_moved.items())
        },
        "events": sorted(
            (e for s in fed.sites.values() for e in s.events),
            key=lambda e: int(e.split()[0].removeprefix("t=")),
        ),
    }


def sample_outputs(fed: Federation) -> dict[str, dict[str, Any]]:
    """The first finished output of each workflow, to show the jobs really ran."""
    seen: dict[str, dict[str, Any]] = {}
    for s in fed.sites.values():
        for job_id, out in sorted(s.outputs.items()):
            wf = job_id.split("/")[1]
            seen.setdefault(wf, {"job": job_id, **out})
    return dict(sorted(seen.items()))


def render(no_trust: dict[str, Any], with_trust: dict[str, Any], outputs: dict[str, Any]) -> str:
    out: list[str] = []
    out.append(
        f"WATER decentralized demo: 3 hospital sites + 1 cloud region, no coordinator, "
        f"{with_trust['ticks']} ticks"
    )
    out.append(
        f"{LIAR} (at hospital-b) reports free room it does not have. Each site only knows what it "
        "is told over the network and what happened to the jobs it sent."
    )
    out.append("")
    out.append("Per site, with earned trust:")
    out.append("")
    out.append(
        "| site | submitted | attempts at home | attempts at peers | hosted for peers | completed "
        "| failed claims | busy | to review | jobs sent to liar | its trust in liar |"
    )
    out.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for name, s in with_trust["sites"].items():
        tl = "-" if name == CLOUD else f"{s['trust_in_liar']:.2f}"
        out.append(
            f"| {name} | {s['submitted']} | {s['ran_at_home']} | {s['sent_to_peers']} | "
            f"{s['hosted_for_peers']} | {s['completed']} | {s['failed_claims']} | {s['busy']} | "
            f"{s['review']} | {s['sent_to_liar']} | {tl} |"
        )
    out.append("")
    out.append(
        "(Attempts include retries after a failed or busy node, so they can exceed submitted.)"
    )
    out.append("")
    out.append("Without vs with earned trust (same jobs, same seed):")
    out.append("")
    out.append(
        "| | completed | failed claims (wasted attempts) | to review | jobs sent to liar "
        "| strict-local jobs run off-site |"
    )
    out.append("|---|---:|---:|---:|---:|---:|")
    for label, r in (("without trust", no_trust), ("with trust", with_trust)):
        t = r["total"]
        liar = sum(s["sent_to_liar"] for s in r["sites"].values())
        out.append(
            f"| {label} | {t['completed']}/{t['submitted']} | {t['failed_claims']} | "
            f"{t['review']} | {liar} | {r['strict_local_jobs_run_off_site']} |"
        )
    out.append("")
    moved = with_trust["data_mb_sent_between_sites"]
    out.append(
        "Data offered between sites (with trust), MB by privacy label: "
        + (", ".join(f"{k} {v}" for k, v in moved.items()) or "none")
        + ". strict-local: "
        + str(moved.get("strict-local", 0))
    )
    out.append("Messages: " + ", ".join(f"{k} {v}" for k, v in with_trust["messages"].items()))
    out.append("")
    out.append("Key events (with trust):")
    for e in with_trust["events"]:
        out.append(f"  {e}")
    out.append("")
    out.append("The workflows really ran; one output of each:")
    for wf, o in outputs.items():
        out.append(f"  {wf}: {json.dumps(o)}")
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="WATER decentralized execution demo")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--ticks", type=int, default=60)
    ap.add_argument("--rate", type=float, default=0.8, help="chance per tick a hospital submits")
    ap.add_argument("--half-life", type=float, default=60.0, help="trust half-life in ticks")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    runs = {}
    for trust in (False, True):
        runs[trust] = run_demo(a.seed, a.ticks, trust=trust, rate=a.rate, half_life=a.half_life)
    no_trust, with_trust = summarise(runs[False]), summarise(runs[True])
    outputs = sample_outputs(runs[True])
    if a.json:
        print(
            json.dumps(
                {"without_trust": no_trust, "with_trust": with_trust, "sample_outputs": outputs},
                indent=2,
            )
        )
    else:
        print(render(no_trust, with_trust, outputs))
    return 0


if __name__ == "__main__":
    sys.exit(main())
