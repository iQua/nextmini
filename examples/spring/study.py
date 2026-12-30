"""Replay Figure 3 with HiGHS on the paper's 50 paired capacity assignments."""

from __future__ import annotations

import csv
import json
import os
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from multiprocessing import get_context
from pathlib import Path
from statistics import median
from time import perf_counter

from cflow_steiner_decompose import Capacities, solve_and_decompose

DATA = Path(__file__).with_name("data")
SIZES = range(4, 13, 2)
RELATIVE_TOLERANCE = 1e-6


@dataclass(frozen=True)
class Case:
    workers: int
    pair: int
    family: str
    capacities: Capacities
    rho_cf: float
    rho_pack: float

    @property
    def label(self) -> str:
        return f"{self.workers} workers, pair {self.pair}, {self.family}"


def load_cases() -> list[Case]:
    """Select the eligible links from the same overlay under each forwarding policy."""
    overlays = {
        (entry["workers"], entry["pair"]): entry["links"]
        for entry in json.loads((DATA / "overlays.json").read_text())
    }
    cases = []
    with (DATA / "fig3-planner.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            n, pair, family = int(row["workers"]), int(row["pair"]), row["family"]
            # Node 1 is the trainer, followed by n workers and four egress relays.
            workers = range(2, n + 2)
            relays = family in ("source_side_egress_relays", "both")
            forwarding = family in ("receiver_forwarding", "both")
            capacities = {
                (u, v): speed
                for u, v, speed in overlays[n, pair]
                if (u == 1 and v in workers)
                or (relays and (u > n + 1 or v > n + 1))
                or (forwarding and u in workers and v in workers)
            }
            cases.append(
                Case(
                    n,
                    pair,
                    family,
                    capacities,
                    float(row["rho_cf_mbps"]),
                    float(row["rho_pack_mbps"]),
                )
            )
    return cases


def _solve(case: Case) -> tuple[float, float, float, float]:
    workers = tuple(range(2, case.workers + 2))
    start = perf_counter()
    result = solve_and_decompose(case.capacities, 1, workers)
    elapsed = perf_counter() - start
    cf_error = abs(result.rho_cf - case.rho_cf) / case.rho_cf
    pack_error = abs(result.rho_pack - case.rho_pack) / case.rho_pack
    gap = abs(result.rho_pack - result.rho_cf) / result.rho_cf
    if not result.realized or max(cf_error, pack_error) > RELATIVE_TOLERANCE:
        raise RuntimeError(
            f"Expected rho_cf={case.rho_cf}, rho_pack={case.rho_pack} Mbps. "
            f"Got {result.rho_cf}, {result.rho_pack} Mbps. "
            f"Realization check passed = {result.realized}."
        )
    return elapsed, cf_error, pack_error, gap


def run_study(jobs: int) -> None:
    """Compare each rate with its recorded value. Optimal tree sets can differ."""
    if not 1 <= jobs <= 24:
        raise ValueError("Choose between 1 and 24 planner processes.")
    cases = load_cases()
    timings: dict[int, list[float]] = {n: [] for n in SIZES}
    worst_cf = worst_pack = worst_gap = (0.0, "")
    # Each spawned process has its own solver and a single BLAS thread.
    os.environ.update(
        OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1"
    )
    start = perf_counter()
    with ProcessPoolExecutor(max_workers=jobs, mp_context=get_context("spawn")) as pool:
        pending = {pool.submit(_solve, case): case for case in cases}
        for i, future in enumerate(as_completed(pending), start=1):
            case = pending[future]
            try:
                elapsed, cf_error, pack_error, gap = future.result()
            except Exception as exc:
                for other in pending:
                    other.cancel()
                raise RuntimeError(f"Failed on {case.label}. {exc}") from exc
            timings[case.workers].append(elapsed)
            worst_cf = max(worst_cf, (cf_error, case.label))
            worst_pack = max(worst_pack, (pack_error, case.label))
            worst_gap = max(worst_gap, (gap, case.label))
            if i % 20 == 0:
                print(f"Verified {i}/{len(cases)} families.", flush=True)
    print(f"HiGHS elapsed time {perf_counter() - start:.2f} s with {jobs} processes")
    print("Workers   Cases   Median (s)   Maximum (s)")
    for n, times in timings.items():
        print(f"{n:7} {len(times):7} {median(times):12.6f} {max(times):13.6f}")
    print(f"Maximum relative error in rho_cf   {worst_cf[0]:.6g}  ({worst_cf[1]})")
    print(f"Maximum relative error in rho_pack {worst_pack[0]:.6g}  ({worst_pack[1]})")
    print(f"Maximum relative realization gap   {worst_gap[0]:.6g}  ({worst_gap[1]})")
