"""Earned trust: how much to believe a node's claims, learned from what happened after.

The question this answers is the one the ``liar`` scenario leaves open: a node reports
"I have free CPU and memory", the allocator believes it, and the job lands on a machine that
cannot run it. Nothing in the report itself can tell an honest node from a wrong one.

Prior art, and where this differs from it:

- BOINC (Anderson, 2018, arXiv 1903.01699) checks results by running each job on two
  unrelated hosts and comparing them. Adaptive replication then re-checks a host less often
  as its run of validated jobs grows. That needs a second host to re-run the job.
- Sonnek, Chandra and Weissman (IEEE TPDS 18(11), 2007) make reliability a statistical
  rating, ``(correct + 1) / (total + 2)``, and count a late answer as a wrong one. They
  still verify by majority vote over a redundancy group of three or more workers.
- Viseu (Kathiravelu et al., Computer Networks 203, 2022) schedules decentralized edge
  workflows with a "Proof of Trust": stake x reputation, faded by the age of the peer's last
  heartbeat, with reputation raised after a served request and cut after an SLA violation.
  ``ViseuPoT`` below re-implements it so the two models can be compared on the same runs.
- FIRM (Kathiravelu, Grbac and Veiga, MIPRO 2016) blacklists services that miss their QoS
  and re-admits them later through a "promoter" that gives them another chance. The decay here
  plays that role without a separate promoter.

WATER cannot rely on either verification step for ``strict-local`` workflows: the data may
not leave the origin site, so there is no second site to re-run the job on. What the origin
site *can* see on its own is the outcome of the placement it made: did the job start and
finish on time on the node that claimed it had room? That outcome is the only evidence used
here. It needs no replication and moves no data.

The rating is Sonnek's estimator with one change. Their counts never forget, so a node that
behaved well for a long time and then starts misreporting keeps a high rating for a long
time. Here each past outcome's weight halves every ``half_life_s`` seconds. A side effect is
deliberate: old failures fade too, so a node that was excluded drifts back towards the
neutral prior and gets a chance to show it has recovered, instead of being banned forever.

Trust is built in phases, simplest first (healthyinc/WATER#18):

1. Now: local. Each site keeps its own ``TrustLedger`` from its own placements, and nothing is
   shared. This is the default everywhere.
2. Planned, only if measured to be needed: sites share what they observed (an outcome on a
   node), not scores. ``python -m water.experiments learning`` measures the trigger: failures
   at one site on a node that another site had already stopped trusting.
3. Later, if ever: stake, ledger and penalties in the style of Viseu or Epicue. ``ViseuPoT``
   and ``HybridTrust`` are here for comparison only.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Protocol

NEUTRAL = 0.5  # the rating of a node with no history: (0 + 1) / (0 + 2)


class TrustModel(Protocol):
    """What the allocator needs from a trust model.

    ``rating`` is in [0, 1]. Below ``floor`` a node gets no new work; below ``caution`` a
    placement on it is allowed but declared degraded. ``heartbeat`` is called whenever a node's
    report arrives (models that ignore report age can do nothing with it).
    """

    floor: float
    caution: float

    def observe(self, node_id: str, ok: bool, now: float) -> None: ...

    def rating(self, node_id: str, now: float) -> float: ...

    def heartbeat(self, node_id: str, now: float) -> None: ...

    def describe(self) -> dict[str, Any]: ...


@dataclass
class _Counts:
    ok: float = 0.0
    total: float = 0.0
    at: float = 0.0  # time the counts were last decayed to


@dataclass
class TrustLedger:
    """Per-node reliability from observed placement outcomes.

    ``half_life_s`` is how long it takes an outcome to count half as much. ``floor`` is the
    rating below which a node is not trusted to take new work. ``caution`` is the rating
    below which a placement on that node is allowed but declared degraded.
    """

    half_life_s: float = 600.0
    floor: float = 0.3
    caution: float = NEUTRAL
    _counts: dict[str, _Counts] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.half_life_s <= 0:
            raise ValueError("half_life_s must be positive")
        if not 0.0 <= self.floor <= self.caution <= 1.0:
            raise ValueError("need 0 <= floor <= caution <= 1")

    def _decayed(self, node_id: str, now: float) -> _Counts:
        c = self._counts.get(node_id)
        if c is None:
            return _Counts(at=now)
        factor = math.pow(0.5, max(0.0, now - c.at) / self.half_life_s)
        return _Counts(c.ok * factor, c.total * factor, now)

    def observe(self, node_id: str, ok: bool, now: float) -> None:
        """Record one outcome: the job ran as the node's claim promised (``ok``) or it did not."""
        c = self._decayed(node_id, now)
        c.total += 1.0
        if ok:
            c.ok += 1.0
        self._counts[node_id] = c

    def rating(self, node_id: str, now: float) -> float:
        """Sonnek's (ok + 1) / (total + 2) over decayed counts; 0.5 for an unknown node."""
        c = self._decayed(node_id, now)
        return (c.ok + 1.0) / (c.total + 2.0)

    def evidence(self, node_id: str, now: float) -> float:
        """How many outcomes the rating rests on, after decay (for the audit)."""
        return self._decayed(node_id, now).total

    def heartbeat(self, node_id: str, now: float) -> None:
        """Report age is not evidence about honesty here, so a heartbeat changes nothing."""

    def describe(self) -> dict[str, Any]:
        return {
            "model": "sonnek-decay",
            "half_life_s": self.half_life_s,
            "floor": self.floor,
            "caution": self.caution,
        }


@dataclass
class ViseuPoT:
    """Viseu's Proof of Trust, re-implemented from its reference code for comparison.

    Source: Kathiravelu, Zaiman, Gichoya, Veiga and Banerjee, "Towards an internet-scale overlay
    network for latency-aware decentralized workflows at the edge", Computer Networks 203 (2022),
    and the model in KathiraveluLab/Viseu (``TrustScoreCalculator.java``, ``Peer.java``):

        trust = stake * reputation * exp(-lambda * seconds since the peer's last heartbeat)

    A new peer starts at reputation 0.5 with stake 1.0. A served request adds 0.1 (up to 10);
    an SLA violation takes away 0.5 (down to 0.1). lambda is 0.0001 per second.

    Only the estimator is taken from Viseu. Viseu's own scheduler adds trust to latency and CPU
    terms (0.6 trust + 0.4 latency - 0.2 cpu) and bursts to the cloud below a score of 2; here
    both models are used by the same allocator with the same ``floor`` and ``caution``, so the
    comparison isolates how each model rates a node. Viseu's trust is not bounded by 1 (stake
    and reputation can grow), so it is capped at 1 to fit the allocator's [0, 1] scale. There
    is no stake in this simulation, so every node keeps the default stake of 1.0.
    """

    lam: float = 0.0001
    reward: float = 0.1
    penalty: float = 0.5
    initial: float = 0.5
    rep_min: float = 0.1
    rep_max: float = 10.0
    stake: float = 1.0
    floor: float = 0.3
    caution: float = NEUTRAL
    _rep: dict[str, float] = field(default_factory=dict)
    _last_heartbeat: dict[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not 0.0 <= self.floor <= self.caution <= 1.0:
            raise ValueError("need 0 <= floor <= caution <= 1")

    def heartbeat(self, node_id: str, now: float) -> None:
        self._last_heartbeat[node_id] = now

    def observe(self, node_id: str, ok: bool, now: float) -> None:
        rep = self._rep.get(node_id, self.initial)
        rep = min(self.rep_max, rep + self.reward) if ok else max(self.rep_min, rep - self.penalty)
        self._rep[node_id] = rep

    def reputation(self, node_id: str) -> float:
        return self._rep.get(node_id, self.initial)

    def rating(self, node_id: str, now: float) -> float:
        age = max(0.0, now - self._last_heartbeat.get(node_id, now))
        raw = self.stake * self.reputation(node_id) * math.exp(-self.lam * age)
        return min(1.0, raw)

    def describe(self) -> dict[str, Any]:
        return {
            "model": "viseu-pot",
            "lambda": self.lam,
            "reward": self.reward,
            "penalty": self.penalty,
            "floor": self.floor,
            "caution": self.caution,
        }


@dataclass
class HybridTrust:
    """Viseu's sharp penalty and the decayed ledger's second chance, in one rating.

    The decayed Sonnek ledger forgives too easily at first: an unknown node that fails once
    rates (0 + 1) / (1 + 2) = 0.33, still above the floor, so a lying node gets a second job.
    Viseu's Proof of Trust punishes hard (a failure costs five times what a success earns) but
    never forgets: an honest node that fails once on moving load sits at 0.1 for good, because
    reputation only rises with work it no longer gets.

    This model keeps the ledger's Beta-style rating and its decay, and borrows Viseu's
    asymmetry: a failure counts ``failure_weight`` times as much as a success,

        rating = (ok + 1) / (ok + failure_weight * failed + 2)     over decayed counts.

    What that does:
    - an **unknown node that fails** drops below the floor at once (1 / (w + 2) < 0.3 for w >= 2),
      like Viseu;
    - a node with a **record of good jobs** survives one failure (e.g. ok = 3: 4 / (3 + w + 2)),
      unlike Viseu;
    - every count fades with ``half_life_s``, so a shut-out node drifts back towards 0.5 and is
      tried again, like the ledger (and FIRM's promoter).
    """

    failure_weight: float = 3.0
    half_life_s: float = 600.0
    floor: float = 0.3
    caution: float = NEUTRAL
    _counts: dict[str, tuple[float, float, float]] = field(default_factory=dict)  # ok, failed, at

    def __post_init__(self) -> None:
        if self.failure_weight < 1.0:
            raise ValueError("failure_weight must be at least 1")
        if self.half_life_s <= 0:
            raise ValueError("half_life_s must be positive")
        if not 0.0 <= self.floor <= self.caution <= 1.0:
            raise ValueError("need 0 <= floor <= caution <= 1")

    def _decayed(self, node_id: str, now: float) -> tuple[float, float]:
        ok, failed, at = self._counts.get(node_id, (0.0, 0.0, now))
        factor = math.pow(0.5, max(0.0, now - at) / self.half_life_s)
        return ok * factor, failed * factor

    def observe(self, node_id: str, ok: bool, now: float) -> None:
        good, bad = self._decayed(node_id, now)
        self._counts[node_id] = (good + (1.0 if ok else 0.0), bad + (0.0 if ok else 1.0), now)

    def rating(self, node_id: str, now: float) -> float:
        good, bad = self._decayed(node_id, now)
        return (good + 1.0) / (good + self.failure_weight * bad + 2.0)

    def heartbeat(self, node_id: str, now: float) -> None:
        """Report age is handled by telemetry freshness, not by trust."""

    def describe(self) -> dict[str, Any]:
        return {
            "model": "hybrid",
            "failure_weight": self.failure_weight,
            "half_life_s": self.half_life_s,
            "floor": self.floor,
            "caution": self.caution,
        }


TRUST_MODELS = ("sonnek", "viseu", "hybrid")


def make_trust(name: str, *, half_life_s: float = 600.0) -> TrustModel:
    """Build a trust model by name: ``sonnek`` (decayed Sonnek, the default and phase 1),
    ``viseu`` (Viseu's Proof of Trust) or ``hybrid`` (Viseu's penalty with the ledger's decay);
    the last two are for comparison only."""
    if name == "sonnek":
        return TrustLedger(half_life_s=half_life_s)
    if name == "viseu":
        return ViseuPoT()
    if name == "hybrid":
        return HybridTrust()
    raise ValueError(f"unknown trust model {name!r}; choose from {TRUST_MODELS}")
