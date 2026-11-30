# Measured Workload and CloudSim Plus 8.5.7 Benchmark (11 Provinces + Elastic)

The profile at `output/cloudsim_benchmark/workload_profile.csv` is generated
from **all 11 real Silver TEDP partitions** (`240,768` Silver rows / `240,240` Gold rows, `239,976` ANN training samples after `pm25_lag48` dropna) and real Global ANN training (`128×2` GELU+BatchNorm + Direct Multi-Horizon 7-day). It contains **11 MAP tasks** and **1 REDUCE ANN task**. Its separate measurement run does not overwrite the production model checkpoint in `output/global_ann_4y/`.

To repeat the 11-province measurement and CloudSim Plus 8.5.7 simulation:

```bash
docker build -f Dockerfile.spark -t airquality-spark:3.5.1 .
docker run --rm -m 8g --cpus 4 -v "${PWD}:/workspace" -w /workspace airquality-spark:3.5.1 python3 work_load.py --epochs 80 --patience 50
docker run --rm -m 8g --cpus 4 -v "${PWD}:/workspace" -w /workspace airquality-spark:3.5.1 python3 code/simulation/measure_storage.py
python code/simulation/run_cloudsim_benchmark.py --engine cloudsim --c2-core-factor 1.3 --output output/cloudsim_benchmark/cloudsim_c2_sensitivity.csv
python code/simulation/run_cloudsim_benchmark.py --engine cloudsim --c2-core-factor 1.0 --output output/cloudsim_benchmark/cloudsim_results.csv
python code/simulation/analyze_cloud_costs.py
```

The CloudSim command starts the official Java **CloudSim Plus 8.5.7** engine in a
Maven/JDK 25 Docker container (`maven:3.9-eclipse-temurin-25`). It writes `cloudsim_plan.csv` (12 scenarios = 3 scales × 4 configs: `single`, `balanced`, `max_parallel`, `elastic`), `cloudsim_events.csv` (actual start, finish, and VM lifecycle timestamps), and `cloudsim_results.csv`. `--engine analytic` runs the matching Python analytic model separately.

`work_load.py` automatically discovers all available Silver TEDP province partitions (handling Spark's URL-encoded `%20` Hive partition names via `urllib.parse.unquote`) unless `--provinces` supplies an explicit subset. Include `Hà Nội` when overriding the selection, since `measure_storage.py` uses it as the representative partition-pruned query province. Before timing the 11 MAP tasks, `work_load.py` executes four real Gold transformations as a Spark JVM/Catalyst warmup.

`storage_benchmark.csv` is measured on the exact same 11 provinces (`1x = 240,768`, `10x = 2,407,680`, `50x = 12,038,400` rows), timing real Spark full CSV scans vs partition-pruned Parquet reads.

### Simulation Assumptions & Billing Semantics
- Measured process-tree CPU seconds are converted to Cloudlet lengths using an assumed reference rate of `1,000 MIPS/vCPU` (with optional `--c2-core-factor` for C2 instances; default `1.0`, sensitivity tested at `1.3`).
- Models `30s` VM boot, shared-storage ingress and remote-worker Gold transfer at `1 Gbps`, LPT scheduling, one global ANN reduction after all MAP tasks + transfers complete, and a `0.2s` CloudSim event-order margin.
- **Static vs Elastic VM Lifecycle:**
  - `single` (`1 × e2-standard-2`), `balanced` (`3 × e2-standard-4`), and `max_parallel` (`11 × c2-standard-8`, scaled dynamically to `1 VM/province`) keep all VMs allocated until the global ANN task finishes.
  - `elastic` (`3 × e2-standard-4` for MAP → `1 × e2-standard-4` for REDUCE) configures CloudSim Plus `DatacenterBrokerSimple.setVmDestructionDelayFunction` so worker VMs (`vm_id > 0`) are released right after their final MAP Cloudlet and Gold transfer finish, while VM 0 remains alive through the global ANN task.
- Per-second compute billing with a 60-second minimum applies to each VM's actual CloudSim destruction timestamp. `10x` and `50x` CPU demand is a linear extrapolation of measured `1x` CPU core-seconds; storage read latencies are measured on physically replicated datasets.
