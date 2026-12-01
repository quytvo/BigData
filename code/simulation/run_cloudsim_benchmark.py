"""Run measured province and ANN work in CloudSim Plus (or analytic mode).

The profile is measured on a reference host. CPU seconds are core-seconds;
ideal core scaling is an explicit simulation assumption, not a GCP measurement.
"""
from __future__ import annotations

import argparse
import csv
import math
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "output" / "cloudsim_benchmark"
VM = {
    "single": ("e2-standard-4", 4, 16, 0.1472, 1),
    "balanced": ("e2-standard-4", 4, 16, 0.1472, 3),
    "max_parallel": ("e2-standard-4", 4, 16, 0.1472, 11),
    "elastic": ("e2-standard-4", 4, 16, 0.1472, 3),
}
CONFIG_ORDER = ("single", "balanced", "max_parallel", "elastic")
ELASTIC_CONFIGS = {"elastic"}
CONFIG_NAMES = {
    "single": "Config 1 (Single VM)",
    "balanced": "Config 2 (Balanced Cluster)",
    "max_parallel": "Config 3 (Max-Parallel Cluster)",
    "elastic": "Config 4 (Elastic Cluster)",
}


def vm_count_for(key: str, n_tasks: int) -> int:
    """Return configured cluster VM count (1, 3, 1 VM/province=11, or 3->1 elastic)."""
    if key == "max_parallel":
        return n_tasks
    return VM[key][4]


@dataclass(frozen=True)
class Task:
    province: str
    cpu_seconds: float
    output_mb: float
    input_rows: int = 0
    wall_seconds: float | None = None
    allocated_cores: float = 4.0


def effective_task_seconds(cpu_seconds: float, wall_seconds: float | None,
                           allocated_cores: float, target_cores: float,
                           core_factor: float) -> float:
    """Return per-VM execution time in seconds.

    When measured wall_time_sec is available on the exact same vCPU count as the
    target VM (4 vCPU Docker -> e2-standard-4), use measured wall_time_sec directly
    instead of assuming ideal 100% intra-node multi-core scaling (cpu_sec / cores).
    """
    if (wall_seconds is not None and wall_seconds > 0
            and abs(target_cores - allocated_cores) < 1e-6):
        return wall_seconds / core_factor
    return cpu_seconds / (target_cores * core_factor)


def positive(row: dict, field: str) -> float:
    try:
        value = float(row[field])
    except (KeyError, ValueError) as exc:
        raise ValueError(f"Invalid {field}: {row}") from exc
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"Invalid {field}: {row}")
    return value


def read_profile_with_wall(path: Path) -> tuple[list[Task], float, float | None, float]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    maps = [row for row in rows if row.get("task_stage") == "MAP_DATA_PREP"]
    if not maps or len({row["province_name"] for row in maps}) != len(maps):
        raise ValueError("workload_profile.csv must contain distinct MAP_DATA_PREP provinces")
    ann = [row for row in rows if row.get("task_stage") == "REDUCE_ANN_FULL_TRAIN"]
    if len(ann) != 1:
        raise ValueError("workload_profile.csv must contain one measured REDUCE_ANN_FULL_TRAIN task")
    if any(row.get("measurement_source") != "measured" for row in maps + ann):
        raise ValueError("Profile lacks measured provenance; run work_load.py first")
    if len({row.get("selected_provinces") for row in maps + ann}) != 1:
        raise ValueError("Profile mixes measurements from different province selections")
    if set(ann[0]["selected_provinces"].split("|")) != {row["province_name"] for row in maps}:
        raise ValueError("Global ANN and MAP tasks must cover the same provinces")
    tasks = [
        Task(
            row["province_name"],
            positive(row, "total_cpu_time_sec"),
            positive(row, "output_size_mb"),
            int(positive(row, "input_rows")),
            positive(row, "wall_time_sec") if row.get("wall_time_sec") else None,
            positive(row, "allocated_cores") if row.get("allocated_cores") else 4.0,
        )
        for row in maps
    ]
    if any(task.input_rows <= 0 for task in tasks):
        raise ValueError("Every measured MAP task must have input rows")
    gold_rows = sum(int(positive(row, "output_rows")) for row in maps)
    ann_rows = int(positive(ann[0], "input_rows"))
    if ann_rows not in (gold_rows, gold_rows - 24 * len(maps)):
        raise ValueError("ANN training rows differ from the measured MAP Gold output")
    ann_wall = positive(ann[0], "wall_time_sec") if ann[0].get("wall_time_sec") else None
    ann_alloc = positive(ann[0], "allocated_cores") if ann[0].get("allocated_cores") else 4.0
    return tasks, positive(ann[0], "total_cpu_time_sec"), ann_wall, ann_alloc


def read_profile(path: Path) -> tuple[list[Task], float]:
    tasks, ann_cpu, _, _ = read_profile_with_wall(path)
    return tasks, ann_cpu


def lakehouse_format_key(table: dict[tuple[str, str], dict], scale: str) -> str:
    """Resolve the active Lakehouse storage format key ('delta lake', 'delta', or 'parquet')."""
    for candidate in ("delta lake", "delta", "parquet"):
        if (scale, candidate) in table:
            return candidate
    raise ValueError(f"Missing Lakehouse storage benchmark row (Delta Lake or Parquet) for scale {scale}")


def read_storage(path: Path, provinces: set[str], expected_rows: int | None = None) -> dict[tuple[str, str], dict]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    if not rows or any(r.get("measurement_source") != "measured" or
                       r.get("engine", "").lower() != "spark" or
                       set(r.get("selected_provinces", "").split("|")) != provinces
                       for r in rows):
        raise ValueError("storage_benchmark.csv must contain Spark measurements on the same provinces")
    query_provinces = {r.get("query_province") for r in rows}
    if len(query_provinces) != 1 or not query_provinces <= provinces:
        raise ValueError("Storage query measurements must target one of the selected provinces")
    table = {(r["scale"], r["format"].lower()): r for r in rows}
    for scale in ("1x", "10x", "50x"):
        lh_fmt = lakehouse_format_key(table, scale)
        for fmt in ("csv", lh_fmt):
            if (scale, fmt) not in table:
                raise ValueError(f"Missing storage benchmark row: {scale} {fmt}")
            if expected_rows is not None:
                observed = int(positive(table[(scale, fmt)], "row_count"))
                factor = int(scale[:-1])
                if observed != expected_rows * factor:
                    raise ValueError(f"Storage row count differs from the MAP workload at {scale} {fmt}")
    return table


def schedule(tasks: list[Task], cores: float, n_vms: int, scale: int,
              io_seconds: float, input_mb: float,
              network_mbps: float, core_factor: float = 1.0) -> tuple[float, list[float], float]:
    # LPT: longest execution demand first, with deterministic province tie-break.
    loads = [0.0] * n_vms
    for task in sorted(
        tasks,
        key=lambda t: (-effective_task_seconds(t.cpu_seconds, t.wall_seconds, t.allocated_cores, cores, core_factor), t.province),
    ):
        node = min(range(n_vms), key=lambda i: (loads[i], i))
        # Shared-storage input crosses the network for every VM. Gold output
        # crosses it only when the worker differs from the ANN reducer (VM 0).
        ingress = input_mb * 8.0 / network_mbps
        reducer_transfer = (task.output_mb * scale * 8.0 / network_mbps
                            if node != 0 else 0.0)
        exec_sec = effective_task_seconds(
            task.cpu_seconds, task.wall_seconds, task.allocated_cores, cores, core_factor
        ) * scale
        loads[node] += exec_sec + io_seconds + ingress + reducer_transfer
    return max(loads), loads, sum(t.cpu_seconds * scale for t in tasks)


def run(profile: Path, storage: Path, output: Path, network_mbps: float,
        boot_seconds: float, c2_core_factor: float) -> list[dict]:
    if min(network_mbps, c2_core_factor) <= 0 or boot_seconds < 0:
        raise ValueError("network_mbps and c2_core_factor must be positive; boot_seconds nonnegative")
    tasks, ann_cpu, ann_wall, ann_alloc = read_profile_with_wall(profile)
    io = read_storage(storage, {task.province for task in tasks},
                      expected_rows=sum(task.input_rows for task in tasks))
    results = []
    for scale_name, factor in (("1x", 1), ("10x", 10), ("50x", 50)):
        baseline = None
        for key in CONFIG_ORDER:
            sku, cores, ram_gb, usd_hour, _ = VM[key]
            n_vms = vm_count_for(key, len(tasks))
            fmt = lakehouse_format_key(io, scale_name)
            row = io[(scale_name, fmt)]
            query_sec = positive(row, "query_1prov_latency_ms") / 1000.0
            scanned_mb = positive(row, "bytes_scanned_mb")
            core_factor = c2_core_factor if sku.startswith("c2-") else 1.0
            map_end, loads, map_cpu = schedule(tasks, cores, n_vms, factor,
                                               query_sec, scanned_mb, network_mbps,
                                               core_factor=core_factor)
            ann_seconds = effective_task_seconds(
                ann_cpu, ann_wall, ann_alloc, cores, core_factor
            ) * factor
            makespan = boot_seconds + map_end + ann_seconds
            if baseline is None:
                baseline = makespan
            # Static clusters bill all VMs until global ANN completes; Elastic
            # releases worker VMs immediately after their final MAP + transfer.
            if key in ELASTIC_CONFIGS:
                active = [boot_seconds + load for load in loads]
                active[0] = makespan
            else:
                active = [makespan] * n_vms
            billed = [max(60.0, math.ceil(seconds)) for seconds in active]
            cost = sum(seconds * usd_hour / 3600.0 for seconds in billed)
            # Cluster vCPU allocation efficiency: measured CPU core-seconds over
            # total allocated vCPU-seconds across the active VM lifecycle.
            cpu_eff = ((map_cpu + ann_cpu * factor) /
                       core_factor /
                       (sum(active) * cores))
            basis = ("measured_4vcpu_wall_time"
                     if ann_wall is not None and all(t.wall_seconds is not None for t in tasks)
                     else "cpu_seconds_div_cores")
            results.append({
                "scale": scale_name, "config": key, "config_name": CONFIG_NAMES[key],
                "region": "asia-southeast1", "vm_type": sku,
                "vm_count": n_vms, "vcpus_per_vm": cores, "ram_gb_per_vm": ram_gb,
                "price_usd_per_hour": usd_hour, "makespan_sec": round(makespan, 4),
                "speedup": round(baseline / makespan, 4),
                "cpu_efficiency_pct": round(100 * cpu_eff, 4),
                "vcpu_allocation_efficiency_pct": round(100 * cpu_eff, 4),
                "mi_calibration_basis": basis,
                "simulated_cost_usd": round(cost, 6),
                "boot_sec": boot_seconds, "network_mbps": network_mbps,
                "c2_core_factor": c2_core_factor, "storage_format": fmt,
                "measured_query_sec_per_province": round(query_sec, 4),
                "measured_scanned_mb_per_province": round(scanned_mb, 4),
                "ann_cpu_seconds_scaled": round(ann_cpu * factor, 4),
                "simulation_engine": "analytic estimate",
            })
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(results[0]))
        writer.writeheader()
        writer.writerows(results)
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", type=Path, default=OUT / "workload_profile.csv")
    parser.add_argument("--storage", type=Path, default=OUT / "storage_benchmark.csv")
    parser.add_argument("--output", type=Path,
                        help="Default: cloudsim_results.csv for CloudSim, analytic_results.csv for analytic mode")
    parser.add_argument("--network-mbps", type=float, default=1000.0)
    parser.add_argument("--boot-seconds", type=float, default=30.0)
    parser.add_argument("--c2-core-factor", type=float, default=1.0,
                        help="Measured c2/e2 per-core throughput ratio; 1 means equal throughput")
    parser.add_argument("--engine", choices=("cloudsim", "analytic"), default="cloudsim",
                        help="Run Java CloudSim Plus by default; analytic is the earlier Python estimate")
    args = parser.parse_args()
    output = args.output or OUT / ("cloudsim_results.csv" if args.engine == "cloudsim"
                                 else "analytic_results.csv")
    if args.engine == "cloudsim":
        from run_cloudsim_plus import run_cloudsim
        rows = run_cloudsim(args.profile, args.storage, output, args.network_mbps,
                            args.boot_seconds, args.c2_core_factor)
    else:
        rows = run(args.profile, args.storage, output, args.network_mbps,
                   args.boot_seconds, args.c2_core_factor)
    for row in rows:
        print(f"{row['scale']:3} {row['config']:12} {row['makespan_sec']:11.2f}s "
              f"speedup={row['speedup']:.2f} cost=${row['simulated_cost_usd']:.6f}")
    print(output)


if __name__ == "__main__":
    main()
