"""Sample workflows for the decentralized demo.

Three small, healthcare-shaped pipelines that really run (pure Python, no dependencies), so the
demo shows execution and not just placement. Each one is described to the allocator only by its
intent: privacy, compute class, latency and data size. The allocator never sees the function.

- ``risk-scoring``: a fixed logistic model scores synthetic patient rows. Patient-level data,
  so it is ``strict-local``: it may only run at the site that holds the data.
- ``cohort-stats``: mean and spread of length of stay per ward over de-identified records.
  Nothing identifying, so ``any`` node may run it, cloud included.
- ``scan-segmentation``: Otsu threshold on a synthetic grayscale scan, then counts the region.
  Images stay on hospital-owned hardware, so it is ``edge-only``: another hospital's edge node
  is allowed, the cloud is not.

The inputs are generated from a seed, so every run is reproducible and no real data is involved.
"""

from __future__ import annotations

import math
import random
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class WorkflowSpec:
    name: str
    privacy: str
    compute: str
    latency: str
    data_size_mb: float
    cpu_share: float  # share of a node's CPU while it runs
    duration: int  # ticks
    run: Callable[[int], dict[str, Any]]


def risk_scoring(seed: int, rows: int = 200) -> dict[str, Any]:
    """Score synthetic patients with a fixed logistic model; count the high-risk ones."""
    rng = random.Random(seed)
    high = 0
    for _ in range(rows):
        age = rng.uniform(20, 90)
        smoker = rng.random() < 0.2
        diabetic = rng.random() < 0.12
        activity_h = rng.uniform(0, 20)
        z = -4.0 + 0.04 * age + 0.9 * smoker + 1.3 * diabetic - 0.02 * activity_h
        if 1.0 / (1.0 + math.exp(-z)) >= 0.5:
            high += 1
    return {"rows": rows, "high_risk": high}


def cohort_stats(seed: int, records: int = 500) -> dict[str, Any]:
    """Mean and standard deviation of length of stay (days) per ward."""
    rng = random.Random(seed)
    wards: dict[str, list[float]] = {"cardiology": [], "oncology": [], "general": []}
    base = {"cardiology": 5.0, "oncology": 9.0, "general": 3.0}
    for _ in range(records):
        ward = rng.choice(sorted(wards))
        wards[ward].append(max(0.5, rng.gauss(base[ward], base[ward] / 3)))
    out: dict[str, Any] = {"records": records}
    for ward, stays in wards.items():
        mean = sum(stays) / len(stays)
        sd = math.sqrt(sum((s - mean) ** 2 for s in stays) / len(stays))
        out[ward] = {"n": len(stays), "mean_days": round(mean, 2), "sd_days": round(sd, 2)}
    return out


def _otsu(pixels: list[int]) -> int:
    hist = [0] * 256
    for p in pixels:
        hist[p] += 1
    total = len(pixels)
    sum_all = sum(i * h for i, h in enumerate(hist))
    best_t, best_var, w_b, sum_b = 0, -1.0, 0, 0.0
    for t in range(256):
        w_b += hist[t]
        if w_b == 0:
            continue
        w_f = total - w_b
        if w_f == 0:
            break
        sum_b += t * hist[t]
        m_b, m_f = sum_b / w_b, (sum_all - sum_b) / w_f
        between = w_b * w_f * (m_b - m_f) ** 2
        if between > best_var:
            best_t, best_var = t, between
    return best_t


def scan_segmentation(seed: int, size: int = 48) -> dict[str, Any]:
    """Segment a bright round region from a noisy synthetic scan with Otsu's threshold."""
    rng = random.Random(seed)
    cx, cy = rng.uniform(15, size - 15), rng.uniform(15, size - 15)
    radius = rng.uniform(6, 12)
    pixels = []
    for y in range(size):
        for x in range(size):
            inside = (x - cx) ** 2 + (y - cy) ** 2 <= radius**2
            value = rng.gauss(180 if inside else 60, 20)
            pixels.append(int(max(0, min(255, value))))
    threshold = _otsu(pixels)
    region = sum(1 for p in pixels if p > threshold)
    return {
        "threshold": threshold,
        "region_px": region,
        "expected_px": round(math.pi * radius**2),
    }


CATALOG: dict[str, WorkflowSpec] = {
    s.name: s
    for s in (
        WorkflowSpec(
            "risk-scoring", "strict-local", "cpu-light", "interactive", 400, 0.2, 2, risk_scoring
        ),
        WorkflowSpec("cohort-stats", "any", "cpu-heavy", "batch", 2_000, 0.5, 4, cohort_stats),
        WorkflowSpec(
            "scan-segmentation", "edge-only", "cpu-heavy", "batch", 1_500, 0.4, 3, scan_segmentation
        ),
    )
}
