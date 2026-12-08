"""Telling a crashed site from a slow one: failure detectors over telemetry heartbeats.

A site that crashes stops gossiping its telemetry. Its last reports sit in every peer's store
until the TTL runs out, and until then a peer can keep sending it work that will never come
back. A failure detector watches when each peer's telemetry arrives and *suspects* a peer that
has gone quiet for too long, so the allocator stops offering it work (``exclude_sites`` in
``water.decision.allocate``).

A crashed site is not a lying one. Suspicion here never lowers trust: trust is about claims that
did not hold (``water/trust.py``); suspicion is about a peer that stopped answering. A suspected
peer that starts gossiping again is trusted exactly as before.

Two detectors, the same pair KathiraveluLab/faultsim compares (it also studies gossip-assisted
and adaptive variants, under jitter, churn and partitions):

- ``FixedTimeout``: suspect a peer once nothing has arrived for ``timeout`` ticks. Simple, but
  one value has to fit every link: too short and a jittery link is suspected while healthy,
  too long and a crash goes unnoticed for longer.
- ``PhiAccrual``: Hayashibara, Defago, Yared and Katayama, "The phi accrual failure detector",
  IEEE SRDS 2004. It learns each peer's normal gap between heartbeats and reports how unlikely
  the current silence is, ``phi = -log10(P(a gap at least this long))``. Suspect above a
  threshold (8 here, i.e. roughly a one-in-10^8 chance the peer is merely late). A peer whose
  gossip is naturally irregular earns a wider margin on its own.

The normal-tail approximation in ``PhiAccrual.phi`` is the logistic one used by Akka's
implementation of the same detector.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import Protocol


class FailureDetector(Protocol):
    name: str

    def heartbeat(self, peer: str, now: float) -> None: ...

    def suspected(self, peer: str, now: float) -> bool: ...


@dataclass
class FixedTimeout:
    """Suspect a peer after ``timeout`` ticks with no heartbeat."""

    timeout: float = 9.0
    name: str = "fixed-timeout"
    _last: dict[str, float] = field(default_factory=dict)

    def heartbeat(self, peer: str, now: float) -> None:
        self._last[peer] = now

    def suspected(self, peer: str, now: float) -> bool:
        last = self._last.get(peer)
        return last is not None and now - last > self.timeout


@dataclass
class PhiAccrual:
    """Hayashibara et al.'s phi accrual detector over each peer's heartbeat gaps.

    ``first_gap`` seeds the history so a peer can be judged before many heartbeats have
    arrived; ``min_std`` stops a perfectly regular peer from being suspected the moment one
    heartbeat is a little late.
    """

    threshold: float = 8.0
    window: int = 100
    first_gap: float = 3.0
    min_std: float = 0.5
    name: str = "phi-accrual"
    _last: dict[str, float] = field(default_factory=dict)
    _gaps: dict[str, deque[float]] = field(default_factory=dict)

    def heartbeat(self, peer: str, now: float) -> None:
        last = self._last.get(peer)
        gaps = self._gaps.setdefault(peer, deque([self.first_gap], maxlen=self.window))
        if last is not None:
            if now <= last:
                return  # several reports from the same peer in one tick count once
            gaps.append(now - last)
        self._last[peer] = now

    def phi(self, peer: str, now: float) -> float:
        last = self._last.get(peer)
        if last is None:
            return 0.0
        gaps = self._gaps[peer]
        mean = sum(gaps) / len(gaps)
        var = sum((g - mean) ** 2 for g in gaps) / len(gaps)
        std = max(self.min_std, math.sqrt(var))
        y = (now - last - mean) / std
        e = math.exp(-y * (1.5976 + 0.070566 * y * y))
        p_later = e / (1.0 + e) if y > 0 else 1.0 - 1.0 / (1.0 + e)
        return -math.log10(max(p_later, 1e-300))

    def suspected(self, peer: str, now: float) -> bool:
        return self.phi(peer, now) > self.threshold


DETECTORS = ("none", "fixed", "phi")


def make_detector(name: str) -> FailureDetector | None:
    if name == "none":
        return None
    if name == "fixed":
        return FixedTimeout()
    if name == "phi":
        return PhiAccrual()
    raise ValueError(f"unknown detector {name!r}; choose from {DETECTORS}")
