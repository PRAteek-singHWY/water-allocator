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
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

NEUTRAL = 0.5  # the rating of a node with no history: (0 + 1) / (0 + 2)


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
