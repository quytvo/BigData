"""Run the measured multi-province workload in the CloudSim Plus Java engine."""
from __future__ import annotations

import csv
import math
import subprocess
from pathlib import Path

from run_cloudsim_benchmark import (
    CONFIG_NAMES, CONFIG_ORDER, ELASTIC_CONFIGS, ROOT, VM,
    effective_task_seconds, lakehouse_format_key, positive, read_profile_with_wall, read_storage, vm_count_for,
)

OUT = ROOT / "output/cloudsim_benchmark"
PROJECT = ROOT / "code/simulation/cloudsim_plus"
IMAGE = "maven:3.9-eclipse-temurin-25"
EVENT_MARGIN_SEC = 0.2  # CloudSim Plus advances events at about 0.1 s granularity.


def write_plan(profile: Path, storage: Path, path: Path, network_mbps: float,
               boot_seconds: float, c2_core_factor: float) -> dict[str, dict]:
    if min(network_mbps, c2_core_factor) <= 0 or boot_seconds < 0:
        raise ValueError("Network and C2 throughput must be positive; boot must be nonnegative")
    tasks, ann_cpu, ann_wall, ann_alloc = read_profile_with_wall(profile)
    io = read_storage(storage, {task.province for task in tasks},
                      expected_rows=sum(task.input_rows for task in tasks))
    basis = ("measured_4vcpu_wall_time"
             if ann_wall is not None and all(t.wall_seconds is not None for t in tasks)
             else "cpu_seconds_div_cores")
    scenarios = {}
    rows = []
    for scale_name, factor in (("1x", 1), ("10x", 10), ("50x", 50)):
        for key in CONFIG_ORDER:
            sku, cores, ram_gb, usd_hour, _ = VM[key]
            n_vms = vm_count_for(key, len(tasks))
            elastic = key in ELASTIC_CONFIGS
            fmt = lakehouse_format_key(io, scale_name)
            sample = io[(scale_name, fmt)]
            io_seconds = positive(sample, "query_1prov_latency_ms") / 1000
            scanned_mb = positive(sample, "bytes_scanned_mb")
            core_factor = c2_core_factor if sku.startswith("c2-") else 1.0
            name = f"{scale_name}_{key}"
            loads = [0.0] * n_vms
            for task_id, task in enumerate(
                sorted(
                    tasks,
                    key=lambda t: (-effective_task_seconds(t.cpu_seconds, t.wall_seconds, t.allocated_cores, cores, core_factor), t.province),
                )
            ):
                vm_id = min(range(n_vms), key=lambda i: (loads[i], i))
                ingress = scanned_mb * 8 / network_mbps
                transfer = task.output_mb * factor * 8 / network_mbps if vm_id else 0.0
                exec_sec = effective_task_seconds(
                    task.cpu_seconds, task.wall_seconds, task.allocated_cores, cores, core_factor
                ) * factor
                length_mi = max(1, round(exec_sec * 1000))
                # Cloudlet delays are relative to VM creation, which is itself
                # submitted after boot_seconds in the Java simulation.
                submit = loads[vm_id] + io_seconds + ingress
                loads[vm_id] += io_seconds + ingress + length_mi / 1000 + transfer
                rows.append((name, n_vms, cores, ram_gb * 1024, boot_seconds,
                             "MAP", task_id, vm_id, length_mi, submit, transfer,
                             "true" if elastic else "false"))
            ann_exec_sec = effective_task_seconds(
                ann_cpu, ann_wall, ann_alloc, cores, core_factor
            ) * factor
            ann_length_mi = max(1, round(ann_exec_sec * 1000))
            rows.append((name, n_vms, cores, ram_gb * 1024, boot_seconds,
                         "ANN", len(tasks), 0, ann_length_mi, max(loads) + EVENT_MARGIN_SEC, 0.0,
                         "true" if elastic else "false"))
            scenarios[name] = dict(scale=scale_name, key=key, sku=sku, cores=cores,
                                   ram_gb=ram_gb, usd_hour=usd_hour, n_vms=n_vms,
                                   n_provinces=len(tasks), elastic=elastic,
                                   fmt=fmt, query_sec=io_seconds, scanned_mb=scanned_mb,
                                   map_cpu=sum(t.cpu_seconds for t in tasks) * factor,
                                   ann_cpu=ann_cpu * factor, core_factor=core_factor,
                                   mi_calibration_basis=basis)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("scenario", "vm_count", "cores", "ram_mb", "boot_sec",
                         "stage", "task_id", "vm_id", "length_mi", "submit_sec",
                         "transfer_sec", "elastic"))
        writer.writerows(rows)
    return scenarios


def container_path(path: Path) -> str:
    try:
        relative = path.resolve().relative_to(ROOT.resolve()).as_posix()
    except ValueError as exc:
        raise ValueError("CloudSim output must be inside the repository mounted in Docker") from exc
    return f"/workspace/{relative}"


def invoke_cloudsim(plan: Path, events: Path) -> None:
    cache = PROJECT / ".m2"
    cache.mkdir(parents=True, exist_ok=True)
    arguments = f'"{container_path(plan)}" "{container_path(events)}"'
    subprocess.run([
        "docker", "run", "--rm", "-v", f"{ROOT}:/workspace",
        "-v", f"{cache}:/root/.m2", "-w", "/workspace/code/simulation/cloudsim_plus",
        IMAGE, "mvn", "-q", "clean", "compile", "exec:java",
        "-Dlogback.configurationFile=/workspace/code/simulation/cloudsim_plus/quiet-logback.xml",
        f"-Dexec.args={arguments}",
    ], check=True)
    if not events.is_file():
        raise RuntimeError("CloudSim Plus did not write an event trace")


def summarize(events: Path, scenarios: dict[str, dict], output: Path,
              network_mbps: float, boot_seconds: float, c2_core_factor: float) -> list[dict]:
    with events.open(encoding="utf-8", newline="") as stream:
        trace = list(csv.DictReader(stream))
    grouped: dict[str, list[dict]] = {name: [] for name in scenarios}
    for event in trace:
        grouped[event["scenario"]].append(event)
    results = []
    for scale_name in ("1x", "10x", "50x"):
        baseline = None
        for key in CONFIG_ORDER:
            name = f"{scale_name}_{key}"
            config = scenarios[name]
            tasks = grouped[name]
            maps = [t for t in tasks if t["task_stage"] == "MAP"]
            ann = [t for t in tasks if t["task_stage"] == "ANN"]
            if len(maps) != config["n_provinces"] or len(ann) != 1:
                raise ValueError(f"Incomplete CloudSim trace for {name}")
            ann_start = float(ann[0]["start_sec"])
            for task in maps:
                if float(task["finish_sec"]) + float(task["transfer_sec"]) > ann_start + 0.01:
                    raise ValueError(f"ANN started before a MAP transfer finished in {name}")
            makespan = float(ann[0]["finish_sec"])
            if baseline is None:
                baseline = makespan
            # Bill actual CloudSim destruction timestamps: static clusters hold
            # all VMs through ANN, while elastic configs release workers after MAP.
            active = [0.0] * config["n_vms"]
            for task in tasks:
                vm_id = int(task["vm_id"])
                active[vm_id] = max(active[vm_id], float(task["vm_finish_sec"]))
            if config["elastic"]:
                if active[0] < makespan or any(seconds <= 0 for seconds in active):
                    raise ValueError(f"Invalid elastic VM lifecycle in {name}")
                for vm_id in range(1, config["n_vms"]):
                    worker_tasks = [t for t in maps if int(t["vm_id"]) == vm_id]
                    if worker_tasks:
                        worker_end = max(float(t["finish_sec"]) + float(t["transfer_sec"]) for t in worker_tasks)
                        if active[vm_id] < worker_end - 0.01:
                            raise ValueError(f"Worker VM {vm_id} destroyed before transfer finished in {name}")
                        if active[vm_id] >= makespan:
                            raise ValueError(f"Elastic worker VM {vm_id} was not released early in {name}")
            elif any(seconds < makespan for seconds in active):
                raise ValueError(f"A VM was destroyed before the global ANN completed in {name}")
            billed = [max(60, math.ceil(seconds)) for seconds in active]
            cost = sum(seconds * config["usd_hour"] / 3600 for seconds in billed)
            cpu_eff = ((config["map_cpu"] + config["ann_cpu"]) / config["core_factor"] /
                       (sum(active) * config["cores"]))
            results.append({
                "scale": scale_name, "config": key, "config_name": CONFIG_NAMES[key],
                "region": "asia-southeast1", "vm_type": config["sku"],
                "vm_count": config["n_vms"], "vcpus_per_vm": config["cores"],
                "ram_gb_per_vm": config["ram_gb"], "price_usd_per_hour": config["usd_hour"],
                "makespan_sec": round(makespan, 4), "speedup": round(baseline / makespan, 4),
                "cpu_efficiency_pct": round(100 * cpu_eff, 4),
                "vcpu_allocation_efficiency_pct": round(100 * cpu_eff, 4),
                "mi_calibration_basis": config["mi_calibration_basis"],
                "simulated_cost_usd": round(cost, 6), "boot_sec": boot_seconds,
                "network_mbps": network_mbps, "c2_core_factor": c2_core_factor,
                "storage_format": config["fmt"],
                "measured_query_sec_per_province": round(config["query_sec"], 4),
                "measured_scanned_mb_per_province": round(config["scanned_mb"], 4),
                "ann_cpu_seconds_scaled": round(config["ann_cpu"], 4),
                "simulation_engine": "CloudSim Plus 8.5.7",
            })
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(results[0]))
        writer.writeheader()
        writer.writerows(results)
    return results


def run_cloudsim(profile: Path, storage: Path, output: Path, network_mbps: float,
                 boot_seconds: float, c2_core_factor: float) -> list[dict]:
    plan = output.with_name("cloudsim_plan.csv")
    events = output.with_name("cloudsim_events.csv")
    container_path(plan)
    container_path(events)
    scenarios = write_plan(profile, storage, plan, network_mbps, boot_seconds, c2_core_factor)
    invoke_cloudsim(plan, events)
    return summarize(events, scenarios, output, network_mbps, boot_seconds, c2_core_factor)
