# water-allocator

[![ci](https://github.com/PRAteek-singHWY/water-allocator/actions/workflows/ci.yml/badge.svg)](https://github.com/PRAteek-singHWY/water-allocator/actions/workflows/ci.yml)

A prototype for **WATER: Workflow Allocation Towards Edge Resources**
(https://github.com/healthyinc/WATER). Sites such as hospitals and a cloud region each decide
for themselves where healthcare workflows should run, with no central coordinator. It is built
around one question the design threads have not asked yet: **what should the allocator do when
it cannot trust its own inputs?** A machine may report room it does not have, look healthy while
refusing every job, or simply crash.

Platform-agnostic by construction. A workflow is an *intent* (privacy, latency, compute,
data size), never a specific tool. Nothing here knows what DICOM, Niffler, or
CONTROL-CORE are.

## In one minute

```bash
git clone https://github.com/PRAteek-singHWY/water-allocator && cd water-allocator
pip install -e .            # Python 3.12+, no dependencies beyond the standard library
python -m water.cluster     # 3 hospitals + a cloud as separate processes; one is killed mid-run
python -m water.cluster --docker   # the same, one container per site, with real link delays
```

The second command prints what each site did, when each live site noticed the crash, and seven
checks (separate processes, privacy, nothing lost, crash detected, no false alarms, no job ran
twice, no errors logged). It exits with an error if any check fails. The third does the same with
Docker, each site in its own container with 40-90 ms round trips between them, and adds a check
that those delays were really there. CI runs both on every push and keeps the logs.
`docker compose up --build` starts the container federation by hand, to watch it and pull the
plug yourself.

| question | result | reproduce |
|---|---|---|
| Can a site stop trusting a node that over-reports its capacity, without re-running jobs? | bad placements 10.8% -> 0.6% on Azure 2019 load and 15.4% -> 1.2% on Alibaba 2018 load (10 seeds each) | `python -m water.experiments trust --trace fixtures/azure2019_normalised.csv` |
| How does that compare with Viseu's Proof of Trust? | On Azure load both cut bad placements below 1% (Viseu 0.4%, decayed rating 0.6%) and neither shuts out an honest node. On the burstier Alibaba load Viseu reaches 1.0% (decayed 1.2%) but shuts out about 0.5 honest nodes per run (0.7 with no liars); the decayed rating shuts out none | same command for Azure; the Alibaba sample is not committed (no licence), see `fixtures/PROVENANCE.md` to fetch it |
| Is a site's own experience enough, or do sites need each other's trust? | In the 3-site demo, learning alone costs about 0.1 failed jobs per run that sharing could have saved, and no honest node is dropped, so trust stays local for now (phase 1) | `python -m water.experiments learning` |
| Do sites notice a crashed peer with no coordinator? | every live site within 3 to 9 ticks, no false alarms, in 11 runs as separate processes; 7 to 8 ticks in containers with 40-90 ms links | `python -m water.cluster`, `python -m water.cluster --docker` |
| Is a slow peer ever taken for a dead one? | it was: with real delay, one job per run ran twice; fixed, and now checked on every run | `python -m water.cluster --docker` |
| Does a strict-local job ever leave its hospital? | no, in any run of any command here | all of the above |

## What is in this repository

| file | what it does |
|---|---|
| `water/intents.py` | what a workflow needs (privacy, compute, latency, data size), never which tool it is |
| `water/telemetry.py` | node reports with declared freshness: fresh, stale or expired |
| `water/policy.py` | pluggable scoring policies |
| `water/decision.py` | the allocator: hard filters, scoring, a confidence gate, then a placement or human review, with an audit record |
| `water/trust.py` | earned trust from job outcomes: decayed Sonnek rating, Viseu's Proof of Trust, a hybrid |
| `water/failure.py` | crash detectors: fixed timeout and phi accrual |
| `water/traces.py` | real machine load from the Azure 2019 and Alibaba 2018 trace samples |
| `water/workflows.py` | three small healthcare-shaped workflows that really run |
| `water/simulate.py` | evaluation harness: one allocator, five scenarios (baseline, stale, liar, refuser, unlabelled) |
| `water/experiments.py` | the many-seed experiments behind the tables below |
| `water/federation.py` | three hospitals and a cloud, no coordinator, in one process with a simulated network |
| `water/wire.py`, `water/peer.py`, `water/cluster.py` | the same sites as separate processes over HTTP, and the launcher with its checks |
| `water/api.py` | the site's HTTP API on FastAPI, with its own documentation at `/docs` |
| `water/links.py`, `water/node.py`, `Dockerfile`, `compose.yaml` | each site as a container: real link delays, least privilege, an agreed start time |
| `water/demo.py` | the one-process federation demo |
| `tests/` | 107 tests; `fixtures/` trace samples and where they came from |

The sections below go from one decision, to its evaluation, to trust, to many sites, to separate
processes, to containers.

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
| refuser | a quarter of nodes report the truth and look healthy, but every job sent to them fails | same as liar: no capacity check can see it, only outcomes can |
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
| refuser | 400 | 306 | 94 | 0 | 0.0% | 17.8% | 17.8% | LOW_CONFIDENCE=36, NO_ELIGIBLE_NODE=58 |
| unlabelled | 400 | 220 | 180 | 0 | 0.0% | 0.0% | 0.0% | INVALID_OR_UNLABELLED_INTENT=108, LOW_CONFIDENCE=29, NO_ELIGIBLE_NODE=43 |

privacy viol. = placed where the TRUE label forbids (target 0). misalloc. = placed on a node that truly cannot run it. SILENT = misallocation on a placement not marked degraded.


`refuser` matches `liar` exactly here: on the synthetic fleet, without a trust model, a node
that refuses and a node that over-reports are the same thing to the allocator, a claim that did
not hold. The command also prints a `misalloc. 2nd half` column (the same rate over the last 200
intents only), which matters once a trust model is learning.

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
- Decentralized execution runs in three forms (below): in one process for experiments, as
  separate processes talking HTTP, and as one container per site with real link delays. All
  three run on one machine; not yet across real machines.
- The sample workflows are plain Python functions run inside each site, not containers of their own.
- It places **one job at a time** on one node. A workflow made of several parts that exchange
  data while running is not modelled: the intent cannot say whether its parts make a one-way
  hand-off (Niffler-style bulk transfer) or a loop that talks every step (a split CONTROL-CORE
  study), the distinction raised in WATER discussion #15. Placing such a workflow would add
  site-to-site latency to the decision, not just free capacity.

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

### Compared with Viseu's Proof of Trust

Viseu (Kathiravelu et al., 2022, reference below) already schedules decentralized edge workflows
with a trust score: **Proof of Trust**, stake x reputation, faded by the age of the peer's last
heartbeat. A peer starts at reputation 0.5; a served request adds 0.1, an SLA violation takes
away 0.5. `water/trust.py` re-implements that model (`ViseuPoT`, from Viseu's
`TrustScoreCalculator.java`) next to the decayed Sonnek ledger, and both are used by the *same*
allocator with the same floor (0.3) and caution (0.5), so only the trust model changes.

```bash
python -m water.experiments trust                                         # synthetic fleet
python -m water.experiments trust --trace fixtures/azure2019_normalised.csv
python -m water.experiments trust --trace fixtures/alibaba2018_normalised.csv  # regenerate locally
```

Bad placements, average over seeds 1 to 10 (worst seed in brackets), and how many *working,
truthfully reporting* nodes each model had shut out by the end of the run. `hybrid` is the
combined model described below.

| node load | scenario | no trust | decayed Sonnek | Viseu PoT | hybrid | honest nodes shut out (Sonnek / Viseu / hybrid) |
|---|---|---:|---:|---:|---:|---:|
| synthetic | liar | 13.0% (31.5%) | 0.6% (2.0%) | 0.4% (1.2%) | 0.5% (1.2%) | 0.0 / 0.0 / 0.0 |
| Azure 2019 | liar | 10.8% (24.0%) | 0.6% (1.5%) | 0.4% (1.0%) | 0.4% (1.0%) | 0.0 / 0.0 / 0.0 |
| Alibaba 2018 | liar | 15.4% (33.0%) | 1.2% (2.5%) | 1.0% (2.0%) | 0.9% (2.0%) | 0.0 / 0.5 / 0.2 |
| Alibaba 2018 | refuser | 11.4% (26.2%) | 1.2% (2.5%) | 1.0% (2.0%) | 0.9% (2.0%) | 0.0 / 0.5 / 0.2 |
| Alibaba 2018 | baseline (nobody lies) | 0.6% (1.5%) | 0.4% (1.2%) | 0.4% (1.0%) | 0.4% (1.0%) | 0.0 / 0.7 / 0.1 |

Privacy violations: 0 in every run.

- **Viseu's model catches a bad node a little sooner.** One failure costs 0.5 of a 0.5
  reputation, so the node is out at once; the decayed Sonnek rating needs about two failures.
- **On real, moving load that same rule also shuts out honest nodes.** With Alibaba load, a node's
  free capacity drifts between reports, so an honest node sometimes fails a job. Under Viseu's
  model one such failure removes it for good (reputation only rises with work it no longer gets),
  and placements drop about 1.5 points. The decay lets it come back, which is also what FIRM's
  "promoter" does for blacklisted services (Kathiravelu, Grbac and Veiga, 2016).
- **Neither dominates.** Viseu's rule is stricter and suits peers that can be re-admitted by other
  means (stake, a ledger); the decay is more forgiving where honest failures are common. That
  suggested mixing them, which is the hybrid below.
- **A refusing node looks exactly like a lying one** to the allocator: both are claims that did
  not hold. With synthetic load the two scenarios give identical numbers; only trace-driven load,
  where honest reports change, separates them a little. Diomede's architecture notes describe
  this case in a real system: an Orthanc node in read-only mode answers its health checks but
  refuses every upload. Diomede now fails over per study; earned trust would also remember it
  for the next study.

### A hybrid: Viseu's penalty, the ledger's decay

The two models fail in opposite ways. The decayed ledger is too lenient at first: an unknown node
that fails once rates (0 + 1) / (1 + 2) = 0.33, still above the 0.3 floor, so a lying node gets a
second job. Viseu is too final: one failure leaves an honest node at 0.1, and it never earns its
way back because it no longer gets work. What separates the two cases is the **track record**: a
failure from a node with no history is suspicious; one failure after a run of good jobs is more
likely bad luck on moving load.

`HybridTrust` keeps the ledger's rating and its decay, and borrows Viseu's asymmetry (Viseu's own
ratio is 5 : 1, +0.1 for a success against -0.5 for a violation). A failure counts
`failure_weight` times as much as a success:

    rating = (ok + 1) / (ok + failure_weight * failed + 2)      over decayed counts

| situation | decayed Sonnek | Viseu PoT | hybrid (weight 3) |
|---|---:|---:|---:|
| unknown node, fails once | 0.33 (still in) | 0.10 (out) | 0.20 (out) |
| 3 good jobs, then fails once | 0.67 | 0.30 (on the floor; out by float rounding) | 0.50 (in) |
| 3 good jobs, then fails twice | 0.57 | 0.10 (out) | 0.36 (in, degraded) |
| 3 good jobs, then fails three times | 0.50 | 0.10 (out) | 0.29 (out) |
| out, then 2 half-lives with no news | drifts back to 0.5 | stays out | drifts back, tried again |

With `failure_weight` 1 it *is* the decayed ledger (a test checks this), so the hybrid changes
exactly one thing. The half-life is the ledger's 600 s.

**How the settings were chosen.** On the synthetic fleet only: weights 2, 3, 5 and half-lives
120, 300, 600 s all gave 0.45% to 0.65% bad placements in `liar` and shut out no honest node, so
the synthetic fleet cannot tell them apart. Weight 3 was picked because it is the smallest that
puts an unknown failing node below the floor with some margin (1/5 = 0.2), while a node with three
good jobs survives one failure. Azure and Alibaba were then run once with those settings; they
were not used for tuning.

**What it gives, on the held-out Alibaba load:** it catches as many bad nodes as Viseu (1.5 of 3
shut out by the end of a `liar` run, against 0.9 for Sonnek), has the fewest bad placements in
`liar` and `refuser` (0.9%, against 1.0% and 1.2%), and shuts out fewer honest nodes than Viseu (0.1 to 0.4 per run,
against 0.5 to 0.7). It is **not free**: Sonnek still shuts out the fewest honest nodes (0.0 to
0.1), and the hybrid places about half a point less work than Sonnek. The differences are small
and rest on 10 seeds, so this is a trade-off to choose, not a winner. The default stays the
decayed ledger; the hybrid is `--trust-model hybrid`.

```bash
python -m water.simulate --scenario all --seed 1 --trust --trust-model hybrid
```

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
- **One process here.** In this section the sites share a Python process and a clock, and the
  network is a queue, which keeps experiments fast and repeatable. The next section runs each
  site as its own process, speaking the same three messages over HTTP.
- **The delays are in the range of real Alaska links.** The demo uses 3 ms inside a site, 40 ms
  between hospitals and 90 ms to the cloud. Public RIPE Atlas measurements from five probes in
  Anchorage, Palmer and Fairbanks (one-hour sample, 2026-12-08) show about 31-60 ms to a Seattle
  anchor (measurement 17926453) and 100-114 ms to Washington DC (29400470). Source: RIPE Atlas,
  RIPE NCC, https://atlas.ripe.net. Only these summary numbers are quoted; no RIPE Atlas data is
  stored in this repository.

### Trust in phases: start local

Following the advice in healthyinc/WATER#18 (keep it simple, phase it), trust grows in steps and
each step has to earn the next:

1. **Local (the default, `--trust-model sonnek`).** Each site rates a node only from the jobs it
   sent there, (ok + 1) / (total + 2) with older outcomes fading. Nothing is shared.
2. **Shared observations.** Sites tell each other what they saw ("my job failed on b-edge-2"),
   not scores. Only worth it if sites keep paying for what another site already learned.
3. **Something like Viseu or Epicue** (stake, ledger, penalties). Kept here only for comparison
   (`--trust-model viseu`, `hybrid`).

`python -m water.experiments learning` measures what phase 1 costs in the federation above:

| lying node | sites that learned it separately | jobs failed on it | failed after another site had already stopped trusting it | honest nodes dropped |
|---|---:|---:|---:|---:|
| b-edge-2 | 0.2 | 1.5 | 0.1 | 0.0 |

Averages over seeds 1 to 10. The fourth column is the most that phase 2 could save: about one
failed job in ten runs. At this size, local trust is enough. The demo is small (four sites, one
lying node, little cross-site work), so this needs measuring again at the number of sites and
nodes a real deployment would have.

## When a site crashes: telling dead from slow

A crashed site stops gossiping, but its last reports stay in every peer's store until they expire,
and until then peers can keep offering it work. `water/failure.py` adds a failure detector per
site over the arrival of each peer's telemetry, the same two strategies KathiraveluLab/faultsim
compares: a **fixed timeout** and **phi accrual** (Hayashibara et al., 2004), which learns each
peer's normal gap and suspects it when the current silence becomes too unlikely. A suspected site's
nodes are dropped like a hard constraint. An offer that gets no answer is retried after a timeout.

A crash is not a lie: neither suspicion nor a timed-out offer lowers trust (a test checks this).

```bash
python -m water.experiments crash
```

hospital-a crashes at tick 30 of 60 and never returns; every hospital submits a job each tick;
gossip every 3 ticks, delay 1 tick plus up to `jitter` extra; average over seeds 1 to 10:

| jitter | detector | dead site still looked usable (ticks) | false suspicions of a live site |
|---:|---|---:|---:|
| 0 | none (telemetry TTL only) | 18.0 | 0.0 |
| 0 | fixed timeout (9 ticks) | 8.0 | 0.0 |
| 0 | phi accrual (threshold 8) | 4.0 | 0.0 |
| 2 | none | 17.4 | 0.0 |
| 2 | fixed timeout | 8.3 | 0.0 |
| 2 | phi accrual | 5.4 | 0.0 |
| 8 | none | 15.9 | 0.0 |
| 8 | fixed timeout | 8.2 | 0.0 |
| 8 | phi accrual | 7.9 | 0.7 |

- **A detector shortens the window in which a dead site still looks usable** from about 18 ticks
  (until its reports expire) to 4-8.
- **Phi accrual is fastest on a steady network but raises false alarms on a very jittery one**
  (0.7 per run at jitter 8), where this fixed timeout happens to be long enough to stay quiet.
  That trade-off is exactly faultsim's research question; the threshold here is not tuned.
- **In this demo it barely changes completed jobs** (about 85% either way): little work crosses
  sites, and the few offers that reach the dead site are retried after the offer timeout, so no
  job is lost, only delayed. The window matters more when more work crosses sites.

## Each site as its own process, over real HTTP

Everything above runs inside one Python process with one clock. `water/peer.py` runs the **same
`Site`** (same allocator, trust model, failure detector and privacy checks) as its own
operating-system process, and `water/cluster.py` starts the three hospitals and the cloud that
way on one machine:

- **No shared memory.** Sites talk only by HTTP: a JSON envelope per message (`water/wire.py`),
  batched per peer. A receiving site rebuilds each message field by field and rejects anything it
  cannot trust (unknown kind or workflow, wrong type, a missing privacy label filled in by
  guessing, a sender that is not a known peer, another wire version).
- **No shared clock object.** Each process reads its own system clock against an agreed start
  time. On one machine that is the same kernel clock; across machines it would rely on NTP.
- **A real crash.** The launcher kills one hospital with `SIGKILL`: no goodbye message, its port
  simply stops answering. The others find out the only way a real site could, from silence
  (phi accrual on gossip arrival times).
- **The launcher decides nothing.** It starts the processes, pulls the plug on one, reads each
  site's `/status` at the end and checks the invariants. The exit code is 0 only if all pass.

```bash
python -m water.cluster                  # or: water-cluster, after pip install -e .
python -m water.cluster --no-crash
python -m water.cluster --logs runs/latest   # keep each site's event log and summary.json
```

One real run (macOS, Python 3.13, the standard-library server), verbatim:

```
WATER: 4 sites as separate processes, HTTP on 127.0.0.1, 0.1 s per tick; workload seed 1, 60 ticks; hospital-a will be killed 30 ticks in
  hospital-a  pid 26943         http://127.0.0.1:53206
  hospital-b  pid 26944         http://127.0.0.1:53207
  clinic-c    pid 26945         http://127.0.0.1:53208
  cloud       pid 26946         http://127.0.0.1:53209
tick 45: killed hospital-a (pid 26943) with SIGKILL

| site | submitted | done | review | sent to peers | hosted for peers | failed claims | timed out | messages sent / lost | trust in liar |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| hospital-a (killed) | 27 | 24 | 1 | 0 | 1 | 0 | 0 | 97 / 0 | 0.5 |
| hospital-b | 49 | 44 | 5 | 5 | 1 | 1 | 0 | 211 / 36 | 0.42 |
| clinic-c | 51 | 50 | 1 | 2 | 0 | 1 | 0 | 104 / 18 | 0.411 |
| cloud | 0 | 0 | 0 | 0 | 4 | 0 | 0 | 208 / 36 | 0.5 |

hospital-a's row is its last /status before it was killed.

Key events (from each site's own log):
  t=20 hospital-a held hospital-a/risk-scoring/0011 for a human: no privacy label
  t=52 clinic-c suspects hospital-a is down
  t=52 hospital-b suspects hospital-a is down
  t=53 cloud suspects hospital-a is down

Checks:
  PASS  separate processes: 4 processes, 4 ports, 4 answered /health
  PASS  privacy: strict-local jobs run at another site: 0; strict-local MB offered to another site: 0; MB offered by label: {'any': 8000, 'edge-only': 4500}
  PASS  nothing lost: hospital-b: 49 = 44 done + 5 review, 0 left; clinic-c: 51 = 50 done + 1 review, 0 left
  PASS  crash detected: all 3 live sites suspected hospital-a, 7 to 8 ticks after the crash
  PASS  no false alarms: none
  PASS  no job ran twice: 93 jobs started at live sites, none twice; late answers: 0
  PASS  no errors logged: no traceback in any site's log

Logs and summary.json: runs/latest
```

The same workload in the in-process simulator (`run_demo(1, 60, crash="hospital-a",
detector="phi")`) gives the same totals for the live hospitals (hospital-b 49 submitted, 44 done,
5 to review; clinic-c 51, 50, 1). Real timing changes the details from run to run: which node a
job lands on, how fast trust in the lying node falls, and when the crash is noticed.

| | in-process simulator | separate processes (11 runs) |
|---|---:|---:|
| crash noticed by every live site | 4 ticks | 3 to 9 ticks |
| false alarms | 0 | 0 (including 3 clusters run at once on one laptop) |
| strict-local jobs that left their hospital | 0 | 0 |
| jobs lost at live hospitals | 0 | 0 |
| messages lost | only those addressed to the dead site | only gossip addressed to the dead site |

Why the spread: sites gossip every 3 ticks, and phi accrual suspects a peer about 6 to 8 ticks
after its last gossip arrived. So the time from the kill depends on where the kill lands in that
rhythm: a site killed just after sending a round of gossip is noticed about 7 ticks later, one
killed just before it sooner, because its silence began earlier. The launcher kills at tick 45,
itself a gossip tick, and whether the dying site got that round out first is a matter of
milliseconds. (An earlier version of this README put the spread down to less regular gossip; the
logs say it is mostly this.)

**Look inside a running site.** Every site answers on its own port:

```bash
curl -s http://127.0.0.1:<port>/health     # {"site": "hospital-b", "ok": true}
curl -s http://127.0.0.1:<port>/status     # counts, trust ratings, suspected peers, messages
curl -s -X POST -d '{"workflow": "risk-scoring"}' http://127.0.0.1:<port>/submit
```

**CI** runs `python -m water.cluster` on every push and keeps each site's log and
`summary.json` as a downloadable artifact (`cluster-run-py3.12`, `cluster-run-py3.13`), so any
run can be checked, not just this one.

What this still does not show:

- **One machine, no distance.** Loopback HTTP is real sockets and real serialisation, but
  messages take well under a millisecond. The next section adds containers with real delays.
- **No authentication.** A site believes the sender named in an envelope if it is a known peer.
  Signed envelopes or mutual TLS come before this leaves a test bed.
- **A crashed site stays down.** Restarting it, and what it should remember, is not handled yet.
- **The sample workflows run inside the site's process,** as Python functions, not as containers.

## Each site in its own container, with real network delays

`compose.yaml` runs the same four sites, one container each, on a private Docker network. This is
the "sample apps (docker, VM…)" shape the WATER threads ask for, and the stack WATER is listed
with on the healthyinc GitHub profile (Python, Docker, FastAPI):

- **Own container, own address.** Each site has its own hostname and IP address
  (`10.77.0.11`-`.20`) and talks to the others only over that network.
- **Real distance.** Each container delays its packets to each peer with Linux traffic control
  (`tc netem`, `water/links.py`) by half the round trip the demo already assumes, so a round
  trip takes **40 ms between hospitals and 90 ms to the cloud**, ±10% jitter. The public RIPE
  Atlas numbers quoted above (31-60 ms from Alaska to Seattle, 100-114 ms to Washington DC)
  bracket these. Each site measures its own round trip to every peer (one TCP handshake, about
  once a second) and shows it in `/status`, so the delay is observed, not just configured.
- **The site API on FastAPI** (`water/api.py`). Same endpoints, checks and answers as the
  standard-library server: both call one shared set of handlers, and every HTTP test in
  `tests/test_peer.py` runs against both. FastAPI adds typed request bodies (strict: a version
  sent as `"1"` is refused, not converted) and interactive documentation at `/docs` on every
  site.
- **Least privilege.** A container starts with only `NET_ADMIN`, `SETUID` and `SETGID`, uses
  `NET_ADMIN` once to set its delays, then switches to an unprivileged user, which drops every
  capability, before it opens a socket (`water/node.py`). The file system is read-only and
  `no-new-privileges` is set. `/status` reports the result (`runtime.uid`,
  `runtime.capabilities`, `0` when none are left), and the launcher checks it.
- **No site in charge.** A one-shot `clock` container writes the agreed start time and exits.
  Ports are published on `127.0.0.1` only.

```bash
docker compose up --build              # each site prints its events; Ctrl-C to stop
docker compose kill -s KILL hospital-a # in another terminal: pull the plug, watch the others notice
curl -s 127.0.0.1:8102/status          # what hospital-b knows; open 127.0.0.1:8102/docs for the API
docker compose down -v

python -m water.cluster --docker       # the crash test in containers, plus a link-delay check
```

The extra check, **link delays**, compares every round trip a live site measured with the one
applied. One real run (Docker Desktop on macOS, Python 3.13 in the containers), verbatim:

```
WATER: 4 sites as separate containers on 10.77.1.0/24, link delays: demo, 0.1 s per tick; workload seed 1, 60 ticks; hospital-a will be killed 30 ticks in
  hospital-a  container 186e00324dcb  http://127.0.0.1:53146
  hospital-b  container 32154e27041d  http://127.0.0.1:53147
  clinic-c    container 1d89267a267b  http://127.0.0.1:53148
  cloud       container d68bb43044de  http://127.0.0.1:53149
tick 45: killed hospital-a (container 186e00324dcb) with SIGKILL

| site | submitted | done | review | sent to peers | hosted for peers | failed claims | timed out | messages sent / lost | trust in liar |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| hospital-a (killed) | 27 | 24 | 1 | 0 | 1 | 0 | 0 | 97 / 0 | 0.5 |
| hospital-b | 49 | 45 | 4 | 6 | 1 | 1 | 0 | 212 / 32 | 0.42 |
| clinic-c | 51 | 50 | 1 | 2 | 0 | 1 | 0 | 104 / 16 | 0.411 |
| cloud | 0 | 0 | 0 | 0 | 5 | 0 | 0 | 209 / 32 | 0.5 |

hospital-a's row is its last /status before it was killed.

Round trips each site measured (TCP connect, median ms; applied in brackets):
  hospital-a  clinic-c 46.12 (40.0), cloud 92.27 (90.0), hospital-b 44.76 (40.0)
  hospital-b  clinic-c 43.72 (40.0), cloud 90.64 (90.0), hospital-a 39.99 (40.0)
  clinic-c    cloud 92.9 (90.0), hospital-a 45.04 (40.0), hospital-b 44.34 (40.0)
  cloud       clinic-c 93.18 (90.0), hospital-a 93.99 (90.0), hospital-b 92.54 (90.0)

Key events (from each site's own log):
  t=20 hospital-a held hospital-a/risk-scoring/0011 for a human: no privacy label
  t=52 clinic-c suspects hospital-a is down
  t=52 hospital-b suspects hospital-a is down
  t=53 cloud suspects hospital-a is down

Checks:
  PASS  separate containers: 4 containers, 4 hostnames, 4 ports, 4 answered /health, 4 running as a non-root user with no capabilities
  PASS  privacy: strict-local jobs run at another site: 0; strict-local MB offered to another site: 0; MB offered by label: {'any': 10000, 'edge-only': 4500}
  PASS  nothing lost: hospital-b: 49 = 45 done + 4 review, 0 left; clinic-c: 51 = 50 done + 1 review, 0 left
  PASS  crash detected: all 3 live sites suspected hospital-a, 7 to 8 ticks after the crash
  PASS  no false alarms: none
  PASS  no job ran twice: 94 jobs started at live sites, none twice; late answers: 0
  PASS  no errors logged: no traceback in any site's log
  PASS  link delays: 6 links measured, each within 11% of the round trip applied

Logs and summary.json: runs/docker
```

| | separate processes (11 runs) | containers with link delays (9 runs) |
|---|---:|---:|
| crash noticed by every live site | 3 to 9 ticks | 7 to 8 ticks |
| false alarms | 0 | 0 |
| strict-local jobs that left their hospital | 0 | 0 |
| jobs lost at live hospitals | 0 | 0 |
| measured round trip vs applied | - | 0% to 19% above |

9 runs of the final code: 8 with a site killed (hospital-a seven times, one of them on the
standard-library server; the cloud once) and one with no crash; every check passed in all of them
(the logs of the runs made before the `no errors logged` check existed were scanned for it
afterwards: none). A measured round trip is a little above the delay applied, as it should be: it
also includes the containers' own networking and scheduling. In containers hospital-b finishes 45
jobs and sends 4 to human review, against 44 and 5 in the simulator and between processes: one job
fewer is held back as too uncertain to place, most likely because peers' reports arrive at
different moments over real links (not yet traced to the job). Every job is still accounted for.
When the cloud was killed, two offers were on their way to it: they timed out and were retried
elsewhere, with no late answer, because the cloud really was dead. That is what the deadline is
for.

### What real delay found: a slow peer taken for a dead one

The first container runs passed every check, but hospital-b reported two offers that **timed
out** and were retried, which never happened between processes. Tracing them led to a bug the
in-process simulator could not show:

- **The deadline assumed one tick per hop.** An offer was retried after "the longest job + 4
  ticks". Over 40-90 ms links, an HTTP hop (connection, batching behind the previous request,
  then the next tick boundary) can take 2 or 3 ticks each way. So a peer that was still running
  the job was taken for a dead one, and the job was retried elsewhere: it **ran twice**.
- **A late answer would be read as the answer to the retry.** A job keeps its id across
  attempts, and an answer only named the job. So a late failure or refusal from the first node
  would be taken as the answer to the second attempt: the site would try a third time while the
  second was still running, and then throw the second attempt's own answer away. (The late
  answers traced in these runs were successes, which happened to be counted once; the code had
  no way to tell.)

The fix (`federation.py`, `peer.py`, `wire.py` version 2):

- **Every answer names the attempt it answers.** An answer to an attempt already given up on is
  counted (`late_answers` in `/status`), still counts as evidence about the node that sent it
  (a node that really failed still loses trust), and finishes the job only if it is a success
  still waiting for an answer (first success wins). It is never read as the answer to another
  attempt.
- **The deadline counts hops in seconds, not ticks:** the longest job, plus one hop each way
  (`--hop`, 0.3 s by default), plus 2 ticks. At 0.1 s per tick that is 12 ticks instead of 8.
  The cost: a job offered to a site that has really crashed waits 0.4 s longer before it is
  retried.
- **A new check, `no job ran twice`,** counts the jobs started at more than one live site.

Five container runs each, same code, the old deadline reproduced with `--hop 0.1` (one tick
per hop, 8 ticks in all) against the default `--hop 0.3` (12 ticks):

| | old deadline: 8 ticks | new deadline: 12 ticks |
|---|---:|---:|
| offers that timed out, per run | 2 | 0 |
| late answers, per run | 3 | 0 |
| jobs that ran twice, per run | 1 | 0 |
| runs where every check passed | 0 of 5 | 5 of 5 |
| crash noticed by every live site | 7 to 8 ticks | 7 to 8 ticks |

With the old deadline every other check still passed: no privacy leak, nothing lost. Before the
new check, the duplicate was silent. Numbering the attempts makes it visible and keeps the
accounting right; the longer deadline is what stops it. A deadline can only make the mistake
rarer, never impossible: a peer slower than the deadline is still taken for a dead one, and
the attempt numbers are what keep that case honest.

A third bug turned up while checking these runs, and it dates from the process step: one
site's count of lost messages was 0 although it kept gossiping to the dead hospital. The kill
had landed while hospital-a was answering that site, and the reply was cut short
(`http.client.IncompleteRead`). The site's sender thread for that peer did not expect that
error and died, so everything it later queued for that peer was neither sent nor counted. Here
the peer was dead anyway; but one malformed reply from a live peer would have cut the link for
good, and that peer would then have suspected a healthy site. A sender now drops the batch,
counts it as lost and carries on (`test_a_reply_cut_short_is_a_lost_batch_not_a_dead_sender`,
which fails on the old code); `/status` shows messages still queued; and a new check, **no
errors logged**, fails any run where a site's log holds a traceback. It was rare (one run in
about thirty), which is why a check, not luck, has to catch it.

The simulator's outputs are unchanged by these fixes, byte for byte: its deadline already
included its own simulated delay, its network delivers at tick boundaries, and it has no
threads to lose. This is the research
question's own case, a slow peer is not a dead one, and it took real distance to find it.

**CI** builds the image and runs `python -m water.cluster --docker` on GitHub's Linux runner on
every push, keeping each container's log and `summary.json` as the `container-run` artifact.

What this still does not show:

- **One machine.** The containers share one kernel (on macOS, Docker Desktop's Linux VM). Sites
  on separate machines would also need synchronised clocks (NTP) and would meet real loss and
  bandwidth limits; here only delay is emulated, fixed per link.
- **No authentication.** Still none: a site believes the sender named in an envelope if it is a
  known peer. Signed envelopes or mutual TLS come next.
- **A crashed site stays down.** Restarting it, and what it should remember, is not handled yet.
- **The sample workflows run inside the site's container,** as Python functions. Running each
  job as its own container would need the site to start containers, which in turn needs access
  to a container runtime; that is a decision to make with the mentors, not a default.

## How the numbers are produced, and what they are not

Every figure in the results table comes from `water/simulate.py` on a **synthetic fleet**:
three sites with three edge nodes each plus four cloud nodes, 400 generated intents per
scenario, random seed 1. In the `liar` scenario a quarter of the nodes keep reporting their
original capacity while their true state is set to 2% free CPU and 100 MB free memory.
17.8% is the share of the 400 intents that were placed on one of those nodes because the
allocator believed the report. It measures the *mechanism* (self-reported telemetry cannot
catch a node that misreports), not a real-world rate. No real hospital or cloud telemetry
was used. Re-run with `--seed` and `--n` to see the variance.

## Where each source is used (and where it is not yet)

| source | what it became here | where | checked by |
|---|---|---|---|
| Sonnek, Chandra, Weissman (2007) | the trust rating `(ok + 1) / (total + 2)`, with decay added | `trust.py` `TrustLedger` | `test_unknown_node_starts_neutral_and_failures_lower_it`, `python -m water.experiments trust` |
| Viseu, Kathiravelu et al. (2022) | Proof of Trust re-implemented as a baseline; the hybrid borrows its sharp failure penalty | `trust.py` `ViseuPoT`, `HybridTrust` | `test_viseu_*`, `test_hybrid_*`, `python -m water.experiments trust` |
| Anderson, BOINC (2020) | the reason for *not* re-running jobs elsewhere: a strict-local job cannot leave its site, so trust comes from outcomes | `trust.py` (design) | argument, not code |
| FIRM, Kathiravelu, Grbac, Veiga (2016) | the idea that a shut-out service can be re-admitted: decay lets a node back in | `trust.py` (decay) | `test_hybrid_decay_lets_a_shut_out_node_back_in` |
| Hayashibara et al. (2004); faultsim | phi accrual crash detection, with a fixed timeout as the baseline | `failure.py` | `test_phi_accrual_*`, `python -m water.experiments crash`, `python -m water.cluster` |
| Diomede architecture notes | telemetry that expires (TTL), and the node that passes health checks but refuses work | `telemetry.py`, `simulate.py` `refuser` | `test_freshness_transitions_fresh_stale_expired`, `test_refuser_nodes_report_the_truth_but_still_fail` |
| Arp et al. (2022) | the "silent misallocation" metric: a failure that passes as success | `simulate.py` | `test_silent_misallocation_counts_only_failures_nobody_flagged` |
| Alibaba 2018 and Azure 2019 traces | real machine load behind node capacity | `traces.py`, `fixtures/` | `test_scenarios_run_on_trace_and_keep_privacy_invariant` |
| RIPE Atlas measurements | a check that the demo's round trips (40 ms, 90 ms) are in the range of real Alaska links; those round trips are now real delays between containers | `links.py` | `test_the_plan_applies_half_of_each_demo_round_trip`, the `link delays` check of `python -m water.cluster --docker` |
| Hemminger, NetEm (2005) | the Linux network emulator that delays each container's packets to each peer | `links.py` | `test_tc_gives_each_peer_its_own_band_and_leaves_other_traffic_alone`, the `link delays` check |
| WATER on the healthyinc GitHub profile: Python, Docker, FastAPI | the site API on FastAPI, and each site as a Docker container | `api.py`, `Dockerfile`, `compose.yaml` | every HTTP test in `test_peer.py` runs on both servers; `python -m water.cluster --docker` |
| Google cluster-data 2011 | a sample is kept, but per-task rows still need aggregating per machine | `fixtures/` | not used yet |
| Conformal Risk Control; Kwon and Kim (2026) | not used yet: the next step for calibrating the confidence threshold | - | - |
| Compute-continuum surveys; the edge privacy review | background for the problem, not code | - | - |
| WATER discussions #2, #3, #7, #9, #10, #15 | scope: tool-agnostic, decentralized, allocation first, sample apps (docker, VM); #15 is the multi-part gap above | `intents.py`, `federation.py`, `compose.yaml` | the tool names appear nowhere in `water/` |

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
  scorer registry; the shape generalized here; and the read-only node that passes health checks
  but refuses uploads, the `refuser` scenario). https://github.com/KathiraveluLab/Diomede
- Kathiravelu, Grbac, Veiga. *A FIRM approach for software-defined service composition.* MIPRO
  (2016) 565-570. (QoS blacklisting and a promoter that re-admits services; cf. trust decay)
  https://github.com/KathiraveluLab/FIRM
- KathiraveluLab/faultsim. *Failure misclassification in distributed clusters under jitter, churn
  and partitions* (fixed timeout, adaptive timeout, gossip suspicion, phi accrual).
  https://github.com/KathiraveluLab/faultsim
- Hayashibara, Defago, Yared, Katayama. *The phi accrual failure detector.* IEEE SRDS (2004).
  https://doi.org/10.1109/RELDIS.2004.1353004
- Hemminger. *Network Emulation with NetEm.* linux.conf.au (2005).
- RIPE Atlas, RIPE NCC. Public ping measurements 17926453 and 29400470 (summary numbers only).
  https://atlas.ripe.net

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

The allocator, simulator and federation use the standard library only. The FastAPI site API is
optional (`pip install -e ".[api]"`; the `dev` extra includes it) and is what the containers
run; without it a site falls back to the standard-library server. Python 3.12+. CI runs the same
checks, plus the demo, the simulator, both experiments, the separate-process crash run and the
container crash run, on every push, and keeps the logs of both runs as artifacts.

## Licence

MIT, see `LICENSE`. The trace samples in `fixtures/` keep their own licences (see
`fixtures/PROVENANCE.md`).
