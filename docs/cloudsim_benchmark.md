# Measured Workload and CloudSim Plus 8.5.7 Benchmark (11 Provinces + Elastic)

The workload profile at `output/cloudsim_benchmark/workload_profile.csv` is generated
from **all 11 real Silver TEDP partitions** (`240,768` Silver rows / `240,240` Gold rows,
`239,976` clean ANN modeling samples after dropping `264` `pm25_lag48` boundary rows) and real
Global ANN training (`128×2` GELU + BatchNorm + Direct Multi-Horizon 7-day, `seed = 42`). It
contains **11 MAP tasks** (`30.91 s` total wall-time, `55.92 s` CPU) and **1 REDUCE ANN task**
(`285.04 s` wall-time, `1,129.38 s` CPU). Its separate profiling run does not overwrite the
production model checkpoint in `output/global_ann_4y/`.

To reproduce the 11-province measurements, CloudSim Plus 8.5.7 simulation, and CLO5 analysis:

```powershell
docker build -f Dockerfile.spark -t airquality-spark:3.5.1 .
docker run --rm -m 8g --cpus 4 -v "${PWD}:/workspace" -w /workspace airquality-spark:3.5.1 python3 work_load.py --epochs 80 --patience 50
docker run --rm -m 8g --cpus 4 -v "${PWD}:/workspace" -w /workspace airquality-spark:3.5.1 python3 code/simulation/measure_storage.py
python code/simulation/run_cloudsim_benchmark.py --engine cloudsim --output output/cloudsim_benchmark/cloudsim_results.csv
python code/simulation/analyze_cloud_costs.py
```

The CloudSim command starts the official Java **CloudSim Plus 8.5.7** engine in a
Maven/JDK 25 Docker container (`maven:3.9-eclipse-temurin-25`). It writes `cloudsim_plan.csv`
(`12` controlled scenarios = `3` scales × `4` configs: `single`, `balanced`, `max_parallel`,
`elastic`), `cloudsim_events.csv` (actual start, finish, and VM lifecycle timestamps), and
`cloudsim_results.csv`. Passing `--engine analytic` runs the matching Python analytic model
independently for cross-verification.

`work_load.py` automatically discovers all available Silver TEDP province partitions (handling
Spark's URL-encoded `%20` Hive partition names via `urllib.parse.unquote`) unless `--provinces`
supplies an explicit subset. Before timing the 11 MAP tasks, `work_load.py` executes four real
Gold transformations as a Spark JVM/Catalyst warmup.

`storage_benchmark.csv` is measured on the exact same 11 provinces (`1x = 240,768`,
`10x = 2,407,680`, `50x = 12,038,400` rows), timing real Spark full CSV scans versus
partition-pruned Snappy Parquet reads (`Hà Nội` filter).

### Controlled Experiment Assumptions & Billing Semantics
- **Wall-Time Calibration:** Cloudlet MI lengths are calibrated directly from measured **4-vCPU `wall_time_sec`** (`1,000 MIPS/vCPU`) rather than dividing total CPU time by `4` (`cpu_sec / 4`), eliminating unrealistic 100% intra-node 4-core scaling bias.
- **Uniform Controlled VM & Storage Configuration:** All 12 scenarios hold VM type (`e2-standard-4`: `4 vCPU`, `16 GB RAM`, `$0.1472/hour` in `asia-southeast1`) and storage format (`Parquet`) constant to isolate pure horizontal scaling and elasticity effects under Amdahl's Law.
- **VM Lifecycle (Static vs. Elastic):**
  - `single` (`1 × e2-standard-4`), `balanced` (`3 × e2-standard-4`), and `max_parallel` (`11 × e2-standard-4`, 1 VM/province) keep all VMs allocated until the global ANN task finishes.
  - `elastic` (`3 → 1 × e2-standard-4`) configures CloudSim Plus `DatacenterBrokerSimple.setVmDestructionDelayFunction` so the two worker VMs (`vm_id > 0`) are released right after their final MAP Cloudlet and Gold transfer finish, while VM 0 remains alive through the global ANN task.
- **Billing, Storage & Sensitivity:** Models `30 s` VM boot, per-second billing with GCP's `60 s/VM` minimum charge, `30 GB` `pd-balanced` boot disks (`$0.11/GB-month`), GCS Class A/B operations, `1 Gbps` ingress/transfer, and 14-month tiered storage (`Hot Standard` + `Bronze Nearline → Cold Archive`). `analyze_cloud_costs.py` also generates `sensitivity_analysis.csv` across boot latency (`0/30/60 s`), cross-zone traffic upper bound (`$0.01/GiB`), `5×` CPU algorithmic training speedup (`$0.1472/h`), and `10×` **priced NVIDIA T4 GPU** training (`n1-standard-4` `$0.234/h` + `1× T4` `$0.420/h` = `$0.6540/h` on VM 0 with `$0.1472/h` CPU MAP workers).
