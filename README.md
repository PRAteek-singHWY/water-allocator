# water-allocator

[![ci](https://github.com/PRAteek-singHWY/water-allocator/actions/workflows/ci.yml/badge.svg)](https://github.com/PRAteek-singHWY/water-allocator/actions/workflows/ci.yml)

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
- The `liar` scenario shows the limit of self-reported telemetry. Earned trust from placement
  outcomes (below) cuts it sharply, but only after a node has been wrong at least once.
- Decentralized execution is a first, in-process version (below): every site decides on its
  own and talks only by message, but the sites still share one Python process and one clock.

## Trace-driven node load (real machines instead of random numbers)

`water/traces.py` replaces the random utilisation with samples from public cluster traces,
normalised to `machine_id, t_s, cpu_util, mem_util`. Small samples live in `fixtures/` with
their source, licence, fetch command and sampling rule in `fixtures/PROVENANCE.md`.

```bash
python -m water.simulate --scenario all --seed 1 --trace fixtures/alibaba2018_normalised.csv
```

The Alibaba 2018 sample is **not committed**: that trace is published without a licence. The
fetch and sampling commands in `fixtures/PROVENANCE.md` rebuild it locally. The Azure 2019 and
Google 2011 samples are included.

Modelling choice, stated so it can be argued with: one simulator tick is one minute of trace
time; honest nodes report every 10 ticks; the telemetry TTL is 30 ticks. Truth moves every tick
with the trace, so even an honest report is up to nine minutes old when it is used.

Alibaba cluster-trace-v2018, 20 machines, 24 hours, seed 1, 400 intents per scenario:

| scenario | placed | review | degraded | privacy viol. | misalloc. | SILENT misalloc. |
|---|---:|---:|---:|---:|---:|---:|
| baseline | 222 | 178 | 0 | 0.0% | 0.2% | 0.2% |
| stale | 177 | 223 | 12 | 0.0% | 0.0% | 0.0% |
| liar | 214 | 186 | 0 | 0.0% | 15.2% | 15.2% |
| unlabelled | 155 | 245 | 0 | 0.0% | 0.0% | 0.0% |

What changed against the synthetic fleet, and what it means:

- **Honest telemetry is not enough either.** The baseline now shows a misallocation with every
  node honest and every report inside the TTL: real load moved between two reports. Small (1 in
  400 here), but it is the mechanism, and it is silent.
- **Real memory pressure sends more work to review.** Alibaba machines run at 87% memory on
  average, so `NO_ELIGIBLE_NODE` roughly doubles. That is the allocator refusing rather than
  squeezing a job onto a node that cannot hold it, which is the intended behaviour.
- **Lying nodes are still the dominant silent failure** (15.2% vs 17.8% synthetic). The number
  moved; the conclusion did not: self-reported telemetry needs an independent check.

These are still simulation numbers. They describe mechanisms on real load curves, not rates in
any real deployment.

## Earned trust: believing a node less after it has been wrong

`water/trust.py` closes part of the gap the `liar` scenario exposes. After a placement, the
origin site sees one thing on its own: whether the job actually ran the way the node's claim
promised. That outcome is recorded per node, and the next decision uses it.

- **Rating** (Sonnek, Chandra and Weissman, 2007): `(ok + 1) / (total + 2)`. A node with no
  history sits at 0.5, neither trusted nor distrusted.
- **Recent behaviour counts more.** Each outcome's weight halves every `half_life_s` (600 s by
  default). Sonnek's counts never forget, so a long-trusted node that starts misreporting would
  stay trusted for a long time. Decay also lets an excluded node drift back to 0.5 and be tried
  again, instead of being banned forever.
- **How the decision uses it.** Below the floor (0.3) a node gets no new work and the audit says
  why. Candidates are ranked by policy score times rating. Between 0.3 and 0.5 a placement is
  allowed but declared degraded. Confidence still comes from the policy score alone.
- **No replication.** BOINC and Sonnek both verify by running the same job on several machines.
  A `strict-local` job cannot be sent to another site to be re-checked, so the only evidence used
  here is the outcome of the placement that was made, observed at the origin site.

```bash
python -m water.simulate --scenario all --seed 1 --trust [--trace fixtures/alibaba2018_normalised.csv]
```

Average over seeds 1 to 10, 400 intents each, outcome seen 5 ticks after placement:

| fleet | scenario | misalloc. without -> with trust | worst seed | placed without -> with trust |
|---|---|---:|---:|---:|
| synthetic | liar | 13.0% -> 0.6% | 31.5% -> 2.0% | 77.0% -> 72.1% |
| synthetic | stale | 2.6% -> 1.4% | 3.8% -> 2.5% | 59.8% -> 57.9% |
| synthetic | baseline | 0.0% -> 0.0% | 0.0% -> 0.0% | 76.9% -> 75.7% |
| Alibaba 2018 | liar | 15.4% -> 1.2% | 33.0% -> 2.5% | 60.1% -> 54.9% |
| Alibaba 2018 | stale | 0.5% -> 0.4% | 1.5% -> 1.2% | 48.8% -> 47.9% |
| Alibaba 2018 | baseline | 0.6% -> 0.4% | 1.5% -> 1.2% | 59.1% -> 57.5% |

Privacy violations stay at 0 in every run. On `strict-local` intents alone, liar misallocations
fall from 13.7 to 1.2 per run (synthetic) and from 12.5 to 1.3 (Alibaba).

What this costs and what it does not do:

- **Fewer placements.** About 5 points more work goes to human review in `liar`, because the
  remaining trusted nodes fit some intents less well. That is the allocator refusing rather than
  guessing, but it is a real cost, and the floor and half-life trade it against safety.
- **A node has to be wrong before it is distrusted.** The first few jobs on a lying node still
  fail. The rating limits how many, it does not prevent the first.
- **The outcome signal is simulated.** Here "the claim held" is read from the simulator's hidden
  state. In a real site it would come from the job's start and finish times; how quickly and how
  reliably that arrives is an open question.
- **Collusion and gaming are out of scope.** A node that behaves well until trusted and then lies
  is slowed down by the decay, not stopped. Sonnek assume independent workers too.

## Decentralized execution: three hospitals and a cloud region, no coordinator

The WATER idea asks for a "demonstration of decentralized execution with sample workflows".
`water/federation.py` turns the single allocator into peers:

```
 hospital-a            hospital-b              clinic-c             cloud
 a-edge-1, a-edge-2    b-edge-1, b-edge-2*     c-edge-1             cloud-1, cloud-2
 own allocator         own allocator           own allocator        (hosts only)
 own telemetry view    own telemetry view      own telemetry view
 own trust ledger      own trust ledger        own trust ledger
        \___________________ Network: Telemetry / Offer / Result ___________________/
                                                       * reports room it does not have
```

- **Each site owns its nodes** and is the only one that can start work on them.
- **Each site allocates its own jobs** with its own view of the others, built only from gossip
  that arrives late (every 3 ticks, one tick in transit). No site holds a reference to another.
- **A remote placement is a request, not an order.** The origin sends an `Offer`; the owner
  checks it and runs it or refuses it. The owner refuses a `strict-local` job from another site
  even though the origin's own filter should never send one, so privacy is enforced twice.
- **Outcomes come back as `Result`s**, and only the origin updates its trust ledger. An honest
  node that has filled up answers `busy` (stale information, no trust penalty); a node that
  accepts a job it has no room for answers `failed` (its claim did not hold).
- **Three sample workflows really run** (`water/workflows.py`, pure Python, seeded synthetic
  inputs): `risk-scoring` (logistic model over patient rows, `strict-local`), `cohort-stats`
  (length of stay per ward, `any`) and `scan-segmentation` (Otsu threshold on a synthetic scan,
  `edge-only`).

```bash
python -m water.demo            # same jobs without and with earned trust
python -m water.demo --json     # everything, including each site's events
```

Average over seeds 1 to 10, 60 ticks, each hospital submits a job with probability 0.8 per tick:

| | completed | wasted attempts on false claims | to human review | strict-local jobs run off-site |
|---|---:|---:|---:|---:|
| without trust | 89.3% | 60.2 (worst seed 67) | 15.4 | 0 |
| with trust | 93.8% | 1.5 (worst seed 3) | 8.9 | 0 |

What this shows, and what it does not:

- **Strict-local work never left its site** in any run, and no strict-local data was ever
  offered over the network. That holds with and without trust; trust is not what protects it.
- **Each site learns on its own.** hospital-b stops using `b-edge-2` after two failures; a site
  that tried it once rates it a little lower; a site that never tried it still rates it 0.5.
  Whether sites should share what they learned is an open design question, deliberately not
  answered here.
- **More honest `busy` replies with trust** (about 17 vs 3 per run): work that used to be wasted
  on the liar now goes to honest nodes that are sometimes full. The allocator's hard filter
  checks memory but not CPU, so the owner's admission check is what catches a CPU-full node.
- **Little work crosses sites** (about 3 remote placements per run with trust). Local nodes win
  on latency, which is the right default for hospital data. A heavier workload (`--rate 1.0`)
  sends more across.
- **Still one process.** Sites share a Python process and a clock, and the network is a queue.
  The next step is to run each site as its own process speaking the same three messages over
  HTTP, so a site can actually go down.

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

Trust without re-running the job
- Anderson. *BOINC: A Platform for Volunteer Computing.* Journal of Grid Computing 18 (2020).
  https://arxiv.org/abs/1903.01699  (result validation by replication, adaptive replication)
- Sonnek, Chandra, Weissman. *Adaptive Reputation-Based Scheduling on Unreliable Distributed
  Infrastructures.* IEEE TPDS 18(11) (2007), 1551-1564. https://doi.org/10.1109/TPDS.2007.1094
  (statistical reliability rating that counts a late result as a wrong one)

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

## How this was built

The research questions, design decisions and reading are mine. Much of the code was written with
AI assistance (Claude) and then reviewed, tested and run by me, in line with the WATER idea's
"Suggested AI Use: AI-Developed".

## Run the tests

```bash
pip install -e ".[dev]"
python -m pytest
ruff check . && mypy water tests
```

The code itself uses the standard library only. Python 3.12+. CI runs the same checks, plus the
demo and the simulator, on every push.

## Licence

MIT, see `LICENSE`. The trace samples in `fixtures/` keep their own licences (see
`fixtures/PROVENANCE.md`).
