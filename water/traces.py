"""Trace-driven node load.

Replaces the random utilisation in the simulator with samples from public cluster traces so the
"realistic node load" claim is backed by real machines. Traces are normalised to one small schema:

    machine_id, t_s, cpu_util, mem_util        (t_s seconds from trace start; utils in 0..1)

Loaders for the public sources live here; the simulator only sees ``TraceFleet``. No dataset is
downloaded at runtime: fixtures/*.csv are small committed samples with provenance in
fixtures/PROVENANCE.md.
"""

from __future__ import annotations

import csv
from bisect import bisect_right
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

NORMALISED_HEADER = ("machine_id", "t_s", "cpu_util", "mem_util")


@dataclass(frozen=True)
class Sample:
    t_s: float
    cpu_util: float  # 0..1 used
    mem_util: float  # 0..1 used


class MachineSeries:
    """Utilisation over time for one machine, with step interpolation."""

    def __init__(self, machine_id: str, samples: Iterable[Sample]) -> None:
        self.machine_id = machine_id
        self._samples = sorted(samples, key=lambda s: s.t_s)
        if not self._samples:
            raise ValueError(f"{machine_id}: no samples")
        self._times = [s.t_s for s in self._samples]

    @property
    def span_s(self) -> float:
        return self._times[-1] - self._times[0]

    def at(self, t_s: float) -> Sample:
        """Most recent sample at or before t_s (wraps around the series so any t works)."""
        if self.span_s <= 0:
            return self._samples[0]
        t = self._times[0] + ((t_s - self._times[0]) % self.span_s)
        i = bisect_right(self._times, t) - 1
        return self._samples[max(i, 0)]


class TraceFleet:
    """A set of machine series that answer 'how loaded is machine m at time t'."""

    def __init__(self, series: dict[str, MachineSeries], source: str) -> None:
        if not series:
            raise ValueError("empty trace")
        self.series = series
        self.source = source

    @property
    def machine_ids(self) -> list[str]:
        return sorted(self.series)

    def free(self, machine_id: str, t_s: float) -> tuple[float, float]:
        """(cpu_free, mem_free_fraction) in 0..1 at time t_s."""
        s = self.series[machine_id].at(t_s)
        return max(0.0, 1.0 - s.cpu_util), max(0.0, 1.0 - s.mem_util)


def _clamp01(x: float) -> float:
    return 0.0 if x < 0 else 1.0 if x > 1 else x


def load_normalised(path: str | Path) -> TraceFleet:
    """Load a fixtures CSV already in the normalised schema."""
    path = Path(path)
    by_machine: dict[str, list[Sample]] = {}
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        missing = [c for c in NORMALISED_HEADER if c not in (reader.fieldnames or [])]
        if missing:
            raise ValueError(f"{path}: missing columns {missing}")
        for row in reader:
            by_machine.setdefault(row["machine_id"], []).append(
                Sample(
                    float(row["t_s"]),
                    _clamp01(float(row["cpu_util"])),
                    _clamp01(float(row["mem_util"])),
                )
            )
    return TraceFleet({m: MachineSeries(m, ss) for m, ss in by_machine.items()}, source=path.name)


# --- converters from raw public-trace layouts to the normalised schema ------------------------


def normalise_alibaba2018(
    raw_csv: str | Path, out_csv: str | Path, max_machines: int | None = None
) -> int:
    """Alibaba cluster-trace-v2018 machine_usage: machine_id,time_stamp,cpu_util_percent,
    mem_util_percent,... (percent 0..100). Returns rows written."""
    return _convert(
        raw_csv,
        out_csv,
        ("machine_id", "time_stamp", "cpu_util_percent", "mem_util_percent"),
        scale=100.0,
        has_header=True,
        max_machines=max_machines,
    )


def normalise_azure2019(
    raw_csv: str | Path, out_csv: str | Path, max_machines: int | None = None
) -> int:
    """Azure 2019 vm_cpu_readings: timestamp,vmid,mincpu,maxcpu,avgcpu (percent 0..100).
    No memory column: mem_util is set equal to avg cpu as a stand-in and flagged in provenance."""
    rows = 0
    src, dst = Path(raw_csv), Path(out_csv)
    seen: dict[str, None] = {}
    with (
        src.open(newline="", encoding="utf-8") as fh,
        dst.open("w", newline="", encoding="utf-8") as out,
    ):
        reader = csv.reader(fh)
        header = next(reader)
        idx = (
            {name: i for i, name in enumerate(header)}
            if "vmid" in header
            else {"timestamp": 0, "vmid": 1, "avgcpu": 4}
        )
        if "vmid" not in header:
            fh.seek(0)
            reader = csv.reader(fh)
        w = csv.writer(out)
        w.writerow(NORMALISED_HEADER)
        for r in reader:
            vm = r[idx["vmid"]]
            if max_machines and vm not in seen and len(seen) >= max_machines:
                continue
            seen.setdefault(vm)
            cpu = float(r[idx["avgcpu"]]) / 100.0
            w.writerow(
                [vm, float(r[idx["timestamp"]]), f"{_clamp01(cpu):.4f}", f"{_clamp01(cpu):.4f}"]
            )
            rows += 1
    return rows


def _convert(
    raw_csv: str | Path,
    out_csv: str | Path,
    cols: tuple[str, str, str, str],
    scale: float,
    has_header: bool,
    max_machines: int | None,
) -> int:
    src, dst = Path(raw_csv), Path(out_csv)
    rows = 0
    seen: dict[str, None] = {}
    with (
        src.open(newline="", encoding="utf-8") as fh,
        dst.open("w", newline="", encoding="utf-8") as out,
    ):
        reader = csv.DictReader(fh) if has_header else csv.DictReader(fh, fieldnames=list(cols))
        w = csv.writer(out)
        w.writerow(NORMALISED_HEADER)
        m_col, t_col, c_col, mm_col = cols
        for r in reader:
            m = r[m_col]
            if max_machines and m not in seen and len(seen) >= max_machines:
                continue
            seen.setdefault(m)
            try:
                cpu = float(r[c_col]) / scale
                mem = float(r[mm_col]) / scale
            except (TypeError, ValueError):
                continue  # blank utilisation rows exist in the raw traces
            w.writerow([m, float(r[t_col]), f"{_clamp01(cpu):.4f}", f"{_clamp01(mem):.4f}"])
            rows += 1
    return rows
