"""Combine measured storage and CloudSim outputs into a CLO5 cost comparison.

The default deployment keeps a regional Cloud Storage bucket and all VMs in
asia-southeast1, with worker VMs in one zone using private addresses. Network
transfer is therefore free; a cross-zone sensitivity estimate is also shown.
"""
from __future__ import annotations

import argparse
import csv
import math
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "output" / "cloudsim_benchmark"
HOT = 0.020             # coursework USD/decimal GB-month
WARM = 0.010
COLD = 0.0025
CROSS_ZONE = 0.01       # Google Cloud USD/GiB, same-region cross-zone VM traffic
PD_BALANCED_GB_MONTH = 0.11  # GCP asia-southeast1 pd-balanced USD/GB-month
BOOT_DISK_GB = 30.0          # Standard 30 GB boot disk per VM
HOURS_PER_MONTH = 730.0
GCS_CLASS_A_PER_10K = 0.005  # Write/list operations (Standard)
GCS_CLASS_B_PER_10K = 0.0004 # Read operations (Standard)
# GCP asia-southeast1 On-Demand GPU VM: n1-standard-4 ($0.234/h) + 1x NVIDIA T4 ($0.420/h)
GPU_T4_VM_USD_PER_HOUR = 0.6540
MB_PER_GB = 1000.0
MB_PER_GIB = 1024.0 * 1024.0 / 1000.0
SCALES = {"1x": 1, "10x": 10, "50x": 50}
CONFIGS = {
    "single": "Parquet",
    "balanced": "Parquet",
    "max_parallel": "Parquet",
    "elastic": "Parquet",
}
MARGINAL_REF = {
    "single": None,
    "balanced": "single",
    "elastic": "single",
    "max_parallel": "balanced",
}


def resolve_province_partition(root: Path, province: str) -> Path:
    direct = root / f"province_name={province}"
    if direct.is_dir():
        return direct
    for candidate in root.glob("province_name=*"):
        if candidate.is_dir() and unquote(candidate.name.split("=", 1)[1]) == province:
            return candidate
    raise FileNotFoundError(root / f"province_name={province}")


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def number(row: dict[str, str], key: str) -> float:
    value = float(row[key])
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"Invalid {key}: {value}")
    return value


def bytes_under(path: Path) -> int:
    if not path.is_dir():
        raise FileNotFoundError(path)
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file() and not p.name.startswith("."))


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def analyze(storage_path: Path, simulation_path: Path, profile_path: Path,
            comparison_path: Path, lifecycle_path: Path,
            bronze_root: Path, weather_root: Path) -> tuple[list[dict], list[dict]]:
    storage = read_csv(storage_path)
    simulation = read_csv(simulation_path)
    profile = read_csv(profile_path)
    maps = [r for r in profile if r.get("task_stage") == "MAP_DATA_PREP"]
    if not maps or len({r["province_name"] for r in maps}) != len(maps):
        raise ValueError("Expected distinct measured province tasks")
    provinces = {r["province_name"] for r in maps}
    n_provinces = len(provinces)
    if any(r.get("measurement_source") != "measured" for r in maps):
        raise ValueError("Gold size must come from measured MAP output")
    gold_mb = sum(number(r, "output_size_mb") for r in maps)
    # The monthly raw TEDP files and downloaded ERA5 files are the immutable
    # Bronze source archives. Derived Bronze CSVs are excluded to avoid copies.
    bronze_mb = (bytes_under(bronze_root / "tedp_raw_monthly") +
                 bytes_under(bronze_root / "era5_cds_blh")) / 1e6
    weather_mb = sum(bytes_under(resolve_province_partition(weather_root, name))
                     for name in provinces) / 1e6

    indexed_storage = {(r["scale"], r["format"].lower()): r for r in storage}
    indexed_sim = {(r["scale"], r["config"]): r for r in simulation}
    present_configs = [cfg for cfg in CONFIGS if ("1x", cfg) in indexed_sim]
    if len(indexed_storage) != 6 or len(present_configs) < 3 or len(indexed_sim) != len(SCALES) * len(present_configs):
        raise ValueError("Expected six storage and complete CloudSim scale/config scenarios")
    if any(r.get("measurement_source") != "measured" or
           r.get("engine", "").lower() != "spark" or
           set(r.get("selected_provinces", "").split("|")) != provinces
           for r in storage):
        raise ValueError("Storage data must be measured by Spark on the same provinces")
    if any(r.get("simulation_engine") != "CloudSim Plus 8.5.7" or
           r.get("region") != "asia-southeast1" for r in simulation):
        raise ValueError("Expected the Singapore CloudSim Plus result")

    comparison: list[dict] = []
    lifecycle: list[dict] = []
    for scale, factor in SCALES.items():
        lh_fmt_key = next(
            (k for k in ("delta lake", "delta", "parquet") if (scale, k) in indexed_storage),
            None,
        )
        if lh_fmt_key is None:
            raise ValueError(f"Missing Lakehouse storage benchmark row for scale {scale}")
        lh_fmt_label = "Delta Lake" if "delta" in lh_fmt_key else "Parquet"
        parquet = indexed_storage[(scale, lh_fmt_key)]
        # Silver TEDP uses the physically measured Delta Lake table. Weather and
        # Gold are actual 1x bytes, linearly sized for hypothetical 10x/50x.
        silver_tedp_mb = number(parquet, "storage_size_mb")
        silver_weather_mb = weather_mb * factor
        gold_scaled_mb = gold_mb * factor
        bronze_scaled_mb = bronze_mb * factor
        hot_gb = (silver_tedp_mb + silver_weather_mb + gold_scaled_mb) / MB_PER_GB
        bronze_gb = bronze_scaled_mb / MB_PER_GB
        hot_month = hot_gb * HOT
        warm_month = bronze_gb * WARM
        cold_month = bronze_gb * COLD
        # The lifecycle is 1 month Nearline, then 13 months Archive. The
        # latter exceeds Archive's 365-day minimum even for 30-day months.
        lifecycle.extend([
            dict(scale=scale, layer="Silver+Gold", class_name="Hot Standard",
                 size_gb=round(hot_gb, 6), rate_usd_gb_month=HOT,
                 months=14, cost_usd=round(14 * hot_month, 8),
                 size_basis=f"measured TEDP {lh_fmt_label}; 1x weather/Gold bytes scaled"),
            dict(scale=scale, layer="Bronze raw", class_name="Warm Nearline",
                 size_gb=round(bronze_gb, 6), rate_usd_gb_month=WARM,
                 months=1, cost_usd=round(warm_month, 8),
                 size_basis="project-wide raw TEDP+ERA5 bytes scaled"),
            dict(scale=scale, layer="Bronze raw", class_name="Cold Archive",
                 size_gb=round(bronze_gb, 6), rate_usd_gb_month=COLD,
                 months=13, cost_usd=round(13 * cold_month, 8),
                 size_basis="project-wide raw TEDP+ERA5 bytes scaled"),
        ])
        scale_results: dict[str, dict] = {}
        for config in present_configs:
            expected_fmt = lh_fmt_label
            sim = indexed_sim[(scale, config)]
            measured = indexed_storage[(scale, lh_fmt_key)]
            if sim["storage_format"].lower() != lh_fmt_key:
                raise ValueError(f"Format mismatch for {scale} {config}: {sim['storage_format']} vs {lh_fmt_key}")
            scan_mb = number(measured, "bytes_scanned_mb") * n_provinces
            # All province queries read the regional bucket. Same-region GCS to
            # Compute Engine traffic is free. Same-zone VM traffic is free.
            # If workers are spread across zones, an upper bound assumes all
            # Gold output crosses one zone boundary on its way to ANN VM 0.
            gold_transfer_gib_upper = (gold_scaled_mb / MB_PER_GIB if config != "single" else 0.0)
            cross_zone_upper = gold_transfer_gib_upper * CROSS_ZONE
            compute = number(sim, "simulated_cost_usd")
            makespan = number(sim, "makespan_sec")
            ref_key = MARGINAL_REF.get(config)
            ref_row = scale_results.get(ref_key) if ref_key else None
            if ref_row is None:
                marginal_usd_minute = 0.0
            else:
                saved_minutes = (float(ref_row["makespan_sec"]) - makespan) / 60.0
                if saved_minutes <= 0:
                    marginal_usd_minute = 0.0
                else:
                    marginal_usd_minute = (compute - float(ref_row["compute_usd_per_run"])) / saved_minutes
            monthly_storage = hot_month + cold_month  # steady state after month 1
            # Boot disk (30 GB pd-balanced/VM billed for active VM hours) + GCS Class A/B ops
            vm_hours_billed = compute / number(sim, "price_usd_per_hour")
            boot_disk_usd = vm_hours_billed * (BOOT_DISK_GB * PD_BALANCED_GB_MONTH / HOURS_PER_MONTH)
            # Class A: 11 province Gold writes + _delta_log JSON commits + list calls; Class B: Silver/Gold + _delta_log reads
            delta_log_class_a = 4 if "delta" in lh_fmt_key else 0
            delta_log_class_b = 6 if "delta" in lh_fmt_key else 0
            gcs_ops_usd = ((n_provinces + 2 + delta_log_class_a) * GCS_CLASS_A_PER_10K / 10000.0
                           + (3 * n_provinces + delta_log_class_b) * GCS_CLASS_B_PER_10K / 10000.0)
            vcpu_eff = sim.get("vcpu_allocation_efficiency_pct", sim["cpu_efficiency_pct"])
            result = dict(
                scale=scale, config=config, vm_type=sim["vm_type"], vm_count=sim["vm_count"],
                format=expected_fmt, makespan_sec=sim["makespan_sec"],
                speedup=sim["speedup"], cpu_efficiency_pct=sim["cpu_efficiency_pct"],
                vcpu_allocation_efficiency_pct=vcpu_eff,
                compute_usd_per_run=round(compute, 6),
                boot_compute_usd=round(number(sim, "boot_sec") *
                                       int(sim["vm_count"]) * number(sim, "price_usd_per_hour") / 3600, 8),
                boot_disk_usd_per_run=round(boot_disk_usd, 8),
                gcs_ops_usd_per_run=round(gcs_ops_usd, 8),
                all_in_compute_usd_per_run=round(compute + boot_disk_usd + gcs_ops_usd, 6),
                min_60s_billing_binds=makespan < 60,
                marginal_compute_usd_per_minute_saved=round(marginal_usd_minute, 8),
                gcs_read_gb_per_run=round(scan_mb / MB_PER_GB, 6),
                same_region_same_zone_io_usd_per_run=0.0,
                cross_zone_gold_transfer_gib_upper=round(gold_transfer_gib_upper, 6),
                cross_zone_io_usd_upper=round(cross_zone_upper, 8),
                hot_standard_usd_per_month=round(hot_month, 8),
                bronze_nearline_month1_usd=round(warm_month, 8),
                bronze_archive_usd_per_month=round(cold_month, 8),
                steady_storage_usd_per_month=round(monthly_storage, 8),
                month1_one_run_total_usd=round(compute + hot_month + warm_month, 8),
                steady_month_one_run_total_usd=round(compute + monthly_storage, 8),
                storage_14_month_usd=round(14 * hot_month + warm_month + 13 * cold_month, 8),
            )
            comparison.append(result)
            scale_results[config] = result
    write_csv(comparison_path, comparison)
    write_csv(lifecycle_path, lifecycle)
    return comparison, lifecycle


def write_sensitivity_analysis(profile_path: Path, storage_path: Path,
                               comparison: list[dict], output_path: Path) -> list[dict]:
    """Generate CLO5 sensitivity analysis (boot time, cross-zone network, ANN speedup, Single vs Elastic)."""
    from run_cloudsim_benchmark import VM, effective_task_seconds, read_profile_with_wall, read_storage, schedule

    tasks, ann_cpu, ann_wall, ann_alloc = read_profile_with_wall(profile_path)
    io = read_storage(storage_path, {t.province for t in tasks},
                      expected_rows=sum(t.input_rows for t in tasks))
    comp_idx = {(r["scale"], r["config"]): r for r in comparison}

    rows: list[dict] = []
    # 1. Direct Single vs Elastic Pareto comparison across 1x, 10x, 50x
    for scale in ("1x", "10x", "50x"):
        s_row = comp_idx[(scale, "single")]
        e_row = comp_idx[(scale, "elastic")]
        b_row = comp_idx[(scale, "balanced")]
        time_saved_sec = float(s_row["makespan_sec"]) - float(e_row["makespan_sec"])
        cost_delta = float(e_row["compute_usd_per_run"]) - float(s_row["compute_usd_per_run"])
        rows.append(dict(
            analysis_group="single_vs_elastic_pareto",
            scenario=f"{scale}_measured_same_zone",
            scale=scale,
            vm0_usd_per_hour=round(float(VM["single"][3]), 4),
            worker_usd_per_hour=round(float(VM["single"][3]), 4),
            single_makespan_sec=round(float(s_row["makespan_sec"]), 2),
            elastic_makespan_sec=round(float(e_row["makespan_sec"]), 2),
            balanced_makespan_sec=round(float(b_row["makespan_sec"]), 2),
            elastic_time_saved_vs_single_sec=round(time_saved_sec, 2),
            elastic_speedup_vs_single=round(float(s_row["makespan_sec"]) / float(e_row["makespan_sec"]), 4),
            single_cost_usd=round(float(s_row["compute_usd_per_run"]), 6),
            elastic_cost_usd=round(float(e_row["compute_usd_per_run"]), 6),
            balanced_cost_usd=round(float(b_row["compute_usd_per_run"]), 6),
            elastic_cost_delta_vs_single_usd=round(cost_delta, 6),
            elastic_cost_delta_vs_single_pct=round(100.0 * cost_delta / float(s_row["compute_usd_per_run"]), 2),
            elastic_savings_vs_balanced_pct=round(100.0 * (1.0 - float(e_row["compute_usd_per_run"]) / float(b_row["compute_usd_per_run"])), 2),
        ))

    # 2. 50x parameter sensitivity: boot_sec, cross-zone network, CPU algo 5x, GPU T4 10x (priced)
    from run_cloudsim_benchmark import lakehouse_format_key
    factor = 50
    sample = io[("50x", lakehouse_format_key(io, "50x"))]
    query_sec = number(sample, "query_1prov_latency_ms") / 1000.0
    scanned_mb = number(sample, "bytes_scanned_mb")
    sku, cores, _, usd_hour, _ = VM["single"]
    cross_zone_50x = float(comp_idx[("50x", "elastic")]["cross_zone_io_usd_upper"])

    # (label, boot_s, ann_accel, extra_net_usd, vm0_usd_hour, worker_usd_hour)
    # GPU T4 scenario charges VM 0 at real GCP asia-southeast1 pricing (n1-standard-4 $0.234/h + T4 $0.420/h = $0.654/h)
    # while keeping short idempotent MAP workers on CPU e2-standard-4 ($0.1472/h).
    variants = [
        ("boot_0s_prewarmed", 0.0, 1.0, 0.0, usd_hour, usd_hour),
        ("boot_30s_baseline", 30.0, 1.0, 0.0, usd_hour, usd_hour),
        ("boot_60s_cold_start", 60.0, 1.0, 0.0, usd_hour, usd_hour),
        ("cross_zone_network_upper", 30.0, 1.0, cross_zone_50x, usd_hour, usd_hour),
        ("ann_5x_faster_cpu_algorithmic", 30.0, 5.0, 0.0, usd_hour, usd_hour),
        ("ann_10x_faster_gpu_t4_priced", 30.0, 10.0, 0.0, GPU_T4_VM_USD_PER_HOUR, usd_hour),
    ]
    for label, boot_s, ann_accel, extra_net_usd, vm0_rate, worker_rate in variants:
        s_map_end, _, _ = schedule(tasks, cores, 1, factor, query_sec, scanned_mb, 1000.0)
        e_map_end, e_loads, _ = schedule(tasks, cores, 3, factor, query_sec, scanned_mb, 1000.0)
        ann_sec = effective_task_seconds(ann_cpu, ann_wall, ann_alloc, cores, 1.0) * factor / ann_accel
        s_ms = boot_s + s_map_end + ann_sec
        e_ms = boot_s + e_map_end + ann_sec
        s_cost = max(60.0, math.ceil(s_ms)) * vm0_rate / 3600.0
        b_cost = max(60.0, math.ceil(e_ms)) * (vm0_rate + 2.0 * worker_rate) / 3600.0 + extra_net_usd
        e_active = [boot_s + ld for ld in e_loads]
        e_active[0] = e_ms
        e_cost = (
            max(60.0, math.ceil(e_active[0])) * vm0_rate / 3600.0
            + sum(max(60.0, math.ceil(sec)) * worker_rate / 3600.0 for sec in e_active[1:])
            + extra_net_usd
        )
        cost_delta = e_cost - s_cost
        rows.append(dict(
            analysis_group="50x_sensitivity",
            scenario=label,
            scale="50x",
            vm0_usd_per_hour=round(vm0_rate, 4),
            worker_usd_per_hour=round(worker_rate, 4),
            single_makespan_sec=round(s_ms, 2),
            elastic_makespan_sec=round(e_ms, 2),
            balanced_makespan_sec=round(e_ms, 2),
            elastic_time_saved_vs_single_sec=round(s_ms - e_ms, 2),
            elastic_speedup_vs_single=round(s_ms / e_ms, 4),
            single_cost_usd=round(s_cost, 6),
            elastic_cost_usd=round(e_cost, 6),
            balanced_cost_usd=round(b_cost, 6),
            elastic_cost_delta_vs_single_usd=round(cost_delta, 6),
            elastic_cost_delta_vs_single_pct=round(100.0 * cost_delta / s_cost, 2),
            elastic_savings_vs_balanced_pct=round(100.0 * (1.0 - e_cost / b_cost), 2),
        ))

    write_csv(output_path, rows)
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage", type=Path, default=OUT / "storage_benchmark.csv")
    parser.add_argument("--simulation", type=Path, default=OUT / "cloudsim_results.csv")
    parser.add_argument("--profile", type=Path, default=OUT / "workload_profile.csv")
    parser.add_argument("--comparison", type=Path, default=OUT / "cost_comparison.csv")
    parser.add_argument("--lifecycle", type=Path, default=OUT / "storage_lifecycle.csv")
    parser.add_argument("--sensitivity", type=Path, default=OUT / "sensitivity_analysis.csv")
    parser.add_argument("--bronze-root", type=Path, default=ROOT / "lakehouse_storage/bronze")
    parser.add_argument("--weather-root", type=Path, default=ROOT / "lakehouse_storage/silver/weather_province")
    args = parser.parse_args()
    rows, _ = analyze(args.storage, args.simulation, args.profile,
                      args.comparison, args.lifecycle, args.bronze_root, args.weather_root)
    write_sensitivity_analysis(args.profile, args.storage, rows, args.sensitivity)
    for row in rows:
        print(f"{row['scale']:3} {row['config']:12} {float(row['makespan_sec']):9.1f}s "
              f"compute=${row['compute_usd_per_run']:.6f} "
              f"storage=${row['steady_storage_usd_per_month']:.6f}/month")
    print(args.comparison)
    print(args.lifecycle)
    print(args.sensitivity)


if __name__ == "__main__":
    main()
