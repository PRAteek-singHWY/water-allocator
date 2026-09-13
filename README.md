# water-allocator

A prototype allocation core for **WATER: Workflow Allocation Towards Edge Resources**
(https://github.com/healthyinc/WATER), built to explore one question the design threads
have not asked yet: **what should the allocator do when it cannot trust its own decision?**

Platform-agnostic by construction. A workflow is an *intent* (privacy, latency, compute,
data size), never a specific tool. Nothing here knows what DICOM, Niffler, or
CONTROL-CORE are.

## What it does

```
intent ──▶ validate ──▶ hard filter (privacy, tier, GPU, memory) ──▶ policy.score
                │                │                                       │
       unlabelled / malformed    no eligible node                        │
                │                │                          confidence ≥ tau ─▶ Placement (+ degraded flag if telemetry stale)
                ▼                ▼                          confidence <  tau ─▶ ReviewItem (ranked candidates attached)
            ReviewItem       ReviewItem
```

Every decision carries an **audit envelope**: the intent, what nodes were known and how
fresh each report was, what was rejected and why, the ranked scores, the confidence, and
the outcome.

- **Telemetry freshness is declared, not assumed.** A report older than the TTL is `stale`
  and forces a `degraded` flag on any placement that relies on it. Beyond twice the TTL
  the node is `expired` and simply not eligible.
- **A missing privacy label means "unknown", never "any".** Such intents go to review.
- **Privacy is a hard filter, not a score penalty.** `strict-local` removes every other
  site before scoring; `edge-only` removes cloud tiers.
- **Policies are pluggable** (`weighted`, `latency-first`) via a registry and the
  `WATER_POLICY` variable; weights are tunable via `WATER_W_*`.

## Evaluation harness

```bash
python -m water.simulate --scenario all --seed 1
```

| scenario | what is injected | what to watch |
|---|---|---|
| baseline | nothing | placed vs review split |
| stale | a third of nodes stop reporting | degraded count rises; misallocations must not be silent |
| liar | a quarter of nodes over-report CPU and memory | misallocation appears; this is the open problem |
| unlabelled | a quarter of intents arrive without a privacy label | all of them land in review |

Metrics: privacy violations against the *true* label (target 0), misallocations against the
*true* node state, and **silent misallocations** (misallocated *and* not marked degraded),
which is the number this design exists to drive down.

## Sample results (`--seed 1`, 400 intents each)

| scenario | n | placed | review | degraded | privacy viol. | misalloc. | SILENT misalloc. | review reasons |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| baseline | 400 | 306 | 94 | 0 | 0.0% | 0.0% | 0.0% | LOW_CONFIDENCE=36, NO_ELIGIBLE_NODE=58 |
| stale | 400 | 242 | 158 | 15 | 0.0% | 2.2% | 2.2% | LOW_CONFIDENCE=74, NO_ELIGIBLE_NODE=84 |
| liar | 400 | 306 | 94 | 0 | 0.0% | 17.8% | 17.8% | LOW_CONFIDENCE=36, NO_ELIGIBLE_NODE=58 |
| unlabelled | 400 | 220 | 180 | 0 | 0.0% | 0.0% | 0.0% | INVALID_OR_UNLABELLED_INTENT=108, LOW_CONFIDENCE=29, NO_ELIGIBLE_NODE=43 |

privacy viol. = placed where the TRUE label forbids (target 0). misalloc. = placed on a node that truly cannot run it. SILENT = misallocation on a placement not marked degraded.


Two things these numbers already show. In `stale`, misallocations happen on nodes whose
report is still inside the TTL but whose real state has drifted: **freshness is not truth**,
so a TTL alone cannot make degradation fully declared. In `liar`, every misallocation is
silent because the allocator has only self-reported telemetry. Both point at the same
missing piece: verification or trust signals about nodes, independent of what they claim.

## Status and honest gaps

- The confidence is a heuristic (winner score times margin). Calibrating it against
  labelled outcomes with an ECE gate is the next step, not done here.
- The `liar` scenario shows the limit of self-reported telemetry; detecting it needs
  verification or trust signals (compare Viseu's Proof-of-Trust), also not done here.
- Single allocator; the decentralized, per-site federation the mentors describe is a
  design question this prototype is meant to inform, not answer.

## How the numbers are produced, and what they are not

Every figure in the results table comes from `water/simulate.py` on a **synthetic fleet**:
three sites with three edge nodes each plus four cloud nodes, 400 generated intents per
scenario, random seed 1. In the `liar` scenario a quarter of the nodes keep reporting their
original capacity while their true state is set to 2% free CPU and 100 MB free memory.
17.8% is the share of the 400 intents that were placed on one of those nodes because the
allocator believed the report. It measures the *mechanism* (self-reported telemetry cannot
catch a node that misreports), not a real-world rate. No real hospital or cloud telemetry
was used. Re-run with `--seed` and `--n` to see the variance.

## References

Problem framing and lineage
- Kathiravelu, Zaiman, Gichoya, Veiga, Banerjee. *Towards an internet-scale overlay network for
  latency-aware decentralized workflows at the edge.* Computer Networks 203 (2022), 108654.
  https://doi.org/10.1016/j.comnet.2021.108654  (Viseu: latency- and reputation-aware peer
  selection in an untrusted edge; the trust gap this prototype's `liar` scenario exposes)
- healthyinc/WATER discussions #2, #3, #7, #9, #10 (mentor scope: platform-agnostic, decentralized
  rather than administratively centralized, allocation and routing first, sample apps as a start).
  https://github.com/healthyinc/WATER/discussions
- KathiraveluLab/Diomede, docs/architecture.md (telemetry daemon with Redis TTL and a pluggable
  scorer registry; the shape generalized here). https://github.com/KathiraveluLab/Diomede

Compute continuum
- Ullah et al. *Orchestration in the Cloud-to-Things Compute Continuum: Taxonomy, Survey and
  Future Directions.* Journal of Cloud Computing (2023). https://arxiv.org/abs/2309.02172
- Rosendo, Costan, Valduriez, Antoniu. *Distributed intelligence on the Edge-to-Cloud Continuum:
  A systematic literature review.* JPDC (2022). https://arxiv.org/abs/2205.01081
- Baghdadi et al. *Harnessing the Computing Continuum across Personalized Healthcare,
  Maintenance and Inspection, and Farming 4.0.* (2024). https://arxiv.org/abs/2403.14650

Deciding when not to decide
- Angelopoulos, Bates, Fisch, Lei, Schuster. *Conformal Risk Control.* ICLR (2024).
  https://arxiv.org/abs/2208.02814  (bounding the rate of a chosen failure, the next step for
  the confidence threshold used here)
- Kwon, Kim. *Conformal selective prediction with cost-aware deferral for clinical triage under
  distribution shift.* Scientific Reports (2026). (calibrate, threshold, defer to a human, in a
  healthcare setting under shift)
- Arp et al. *Dos and Don'ts of Machine Learning in Computer Security.* USENIX Security (2022).
  (evaluation pitfalls this harness tries to avoid: silent failures that pass as success)

Privacy and security at the healthcare edge
- *A Review of Privacy and Security of Edge Computing in Smart Healthcare Systems.* IEEE Access
  (2024). https://ieeexplore.ieee.org/document/10431732

## Run the tests

```bash
python -m pytest
```

Standard library only. Python 3.12+.
