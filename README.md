# Medallion Delta Lakehouse for Distributed Air Quality & Meteorological Data Processing in Vietnam

> **Course Project — Big Data on Cloud Computing (`MSIS406.R12.CTTT`, Faculty: CTTT2023, UIT — VNU-HCM)**  
> **Instructor:** Dr. Phạm Đỗ Kim Chi  
> **Team:** Vo Hoang Quy (`23521322`) · Do Hoang Bao (`23520094`) · Truong Minh Hieu (`23520497`) · Lam Thi Thuy Duong (`23520347`)  
> **Verified Freeze Milestone:** `01/12/2026` *(Delta Lake 3.2.0 + Unified Streaming MERGE + CloudSim Plus 8.5.7 Sync)*

---

## 1. Project Overview

This repository implements an end-to-end distributed data engineering and cloud cost–performance evaluation pipeline for hourly fine particulate matter ($\text{PM}_{2.5}$, in $\mu\text{g/m}^3$) and ERA5 meteorological reanalysis data across **11 representative Vietnamese provinces** (aggregated from 17 national CEM stations with $\ge 80\%$ coverage, `01/01/2024 – 30/06/2026`).

### Core Technical Pillars
1. **Medallion Delta Lakehouse (Bronze Raw – Silver & Gold on Delta Lake 3.2.0):**
   - **Bronze (Immutable Raw):** Asynchronous CEM ingestion (`asyncio` + per-station watermark + atomic rename; `391,805` rows, `117.57 MB`) and Copernicus CDS ERA5 NetCDF4 spatial slicing via `h5py` streaming (`1.29 GB` archive processed at `249.62 MB` Peak RSS), combined with Open-Meteo Historical Archive (`80%` of Silver weather rows; CDS BLH backfill = `20%`).
   - **Silver (Delta Lake 3.2.0):** 100% Native Spark SQL (`0` Python UDFs), static `StructType` schemas, 3-tier physical outlier flagging, rollback of `6,471` synthetic station medians before provincial aggregation, `BroadcastHashJoin` (`0` Shuffle), ACID `_delta_log/` transaction logs with `1` sorted Snappy file per province (`240,768` rows × `34` AQ cols and `19` weather cols), guarded by Spark 3.5 `Observation` API inline auditing and Fail-Fast `assert_dq_gates()`.
   - **Gold (Delta Lake 3.2.0):** Pure Catalyst window feature engineering (`240,240` rows × `70` columns, `58` materialized features, `54.22 MB`, verified against Pandas reference within `< 1e-5`, max abs diff `2.29e-7`), accompanied by sidecar `feature_registry.json` (`gold_v3.0_delta`), native **Delta ACID `replaceWhere`** incremental rebuilds (`[S-24h, E+48h]`, exact parity `atol = 1e-9`), and **Time Travel (`versionAsOf`)**.
2. **Unified Real-Time Stream Processing (`Spark Structured Streaming` + `DeltaTable.merge()`):**
   - File-Stream source with **6-hour Event-Time Watermark**, stateful within-watermark deduplication, 1-hour tumbling windows, durable Checkpointing, `foreachBatch` + **ACID `DeltaTable.merge()`** directly into Silver Delta (`--mode merge-silver`), and scheduled `trigger(availableNow=True)` (`104.62 rows/s`, `0` post-restart duplicates, `~93%` cheaper VM runtime than a 24/7 VM).
3. **Multi-Horizon Forecasting (`Global ANN`, `seed = 42`):**
   - Snapshot-safe Rust `deltalake` (`delta_io.py`) *Projection Pushdown* loads strictly `50 / 70` active columns (`-28.6%` column I/O), selecting `39` low-collinearity features across `239,976` clean samples (chronological `70 / 10 / 20` split; `48,004` test rows).
   - Compact `128×2` GELU Residual MLP + `8`-dim Station Embedding + `7` direct daily heads (`+24h..+168h`) trained with Peak-Weighted Asymmetric Huber Loss (`peak_threshold = 50 µg/m³` aligned to QCVN 05:2023/BTNMT).
   - Ranks **#1 / 6** models (`Test RMSE = 14.28 µg/m³`, `+18.76%` vs. Persistence, `Peak >50 Recall = 62.66%` vs. `55.40%` RF / `54.47%` LightGBM; wins `10 / 11` provinces; Days 1–7 improvement `+18.88% → +32.69%`).
4. **Cloud Infrastructure Simulation & FinOps (`CloudSim Plus 8.5.7`, CLO5):**
   - Workload profiled inside a hard-capped `4-vCPU, 8 GB RAM` Docker container (`airquality-spark:3.5.1` with pre-baked Delta Lake 3.2.0) matching GCP `e2-standard-4`; CloudSim Cloudlets calibrated directly to measured 4-vCPU `wall_time_sec` (avoiding idealized 4-core scaling bias).
   - Controlled 12-scenario matrix (`1x / 10x / 50x` × `Single / Balanced / Max-Parallel / Elastic`, uniform `e2-standard-4 + Delta Lake`) under official `asia-southeast1` GCP pricing (including `_delta_log` GCS Class A/B ops), plus 6 sensitivity analyses (boot latency, cross-zone network, 5× CPU algorithmic speedup, and **accurately priced 10× NVIDIA T4 GPU** at `$0.6540/h`) and 14-month multi-tier storage lifecycle.

---

## 2. Verified Key Metrics (`01/12/2026` Delta Lake 3.2.0 Freeze Baseline)

| Metric / Track | Verified Result | Source Artifact |
| :--- | :--- | :--- |
| **Lakehouse Row Counts (`1x`)** | Silver Delta `240,768` (`11 × 21,888h`) · Gold Delta `240,240 × 70` (`_delta_log/`) · `0` key/float nulls · `0` negatives | [lakehouse_dq_report.txt](output/lakehouse_dq_report.txt) |
| **Spark Delta vs. Pandas Parity** | `59 / 59` columns PASS (`< 1e-5`); max abs diff = **`2.29e-7`**; lags/weather `<= 5.46e-12` | [lakehouse_verification_report.txt](output/lakehouse_verification_report.txt) |
| **Gold Delta ACID `replaceWhere`** | Atomic single-province rebuild `[S-24h, E+48h]` (`v0 → v1`) · Time Travel `versionAsOf=0` · exact parity `atol = 1e-9` | [gold_rebuild_benchmark.csv](output/cloudsim_benchmark/gold_rebuild_benchmark.csv) |
| **Unified Streaming (`MERGE`)** | `104.62 rows/s` (`1,001` rows in `9.57 s`) · drops late `>6h` · ACID `DeltaTable.merge()` · `0` duplicates after crash | [streaming_benchmark.csv](output/cloudsim_benchmark/streaming_benchmark.csv) |
| **Delta Storage (`50x`, `12.04M` rows)** | Delta Lake **`468.09 MB`** vs. CSV `4,383.31 MB` (**`9.36×`** smaller · **`-88.7×`** I/O scan · **`2.71×`** faster ETL · **`14.7×`** faster Hanoi query) | [storage_benchmark.csv](output/cloudsim_benchmark/storage_benchmark.csv) |
| **Forecasting (`+24h`, `48,004` test)** | Global ANN `#1/6`: `RMSE = 14.28 µg/m³` (`+18.76%`) · `Peak >50 Recall = 62.66%` · `10/11` provinces | [baseline_comparison.csv](output/global_ann_4y/baseline_comparison.csv) |
| **Multi-Horizon (Days 1–7)** | Day 1 `14.26 (+18.88%)` → Day 5 `16.50 (+32.69%)` → Day 7 `16.75 (+29.84%)` · `168h` traj. `15.56 (+25.82%)` | [metrics.json](output/global_ann_4y/metrics.json) |
| **CloudSim CLO5 (`50x`, Uniform CPU)** | `Elastic (3 → 1)`: **`93.47%`** vCPU eff., **`2.68×`** faster Gold ETL (`12.7 min`), **`-63.94%`** vs. Balanced, **`-89.94%`** vs. 11 VMs (`$0.7930/run`) | [cost_comparison.csv](output/cloudsim_benchmark/cost_comparison.csv) |
| **CloudSim GPU T4 (`50x`, Priced)** | `1× n1-standard-4+T4 ($0.654/h) + 2× CPU ($0.1472/h)`: Elastic **`1.517×` faster** AND **`-25.30%` cheaper** than Single GPU (`$0.5099` vs. `$0.6825`) | [sensitivity_analysis.csv](output/cloudsim_benchmark/sensitivity_analysis.csv) |
| **14-Month Multi-Tier Storage** | Hot Standard (Delta) + Bronze Nearline (M1) → Cold Archive (M2–14): `$0.08` (`1x`), `$0.80` (`10x`), **`$3.98`** (`50x`) | [storage_lifecycle.csv](output/cloudsim_benchmark/storage_lifecycle.csv) |

---

## 3. Reproducibility Guide (End-to-End Execution)

### Prerequisites
- **Recommended (Reproducible Container):** Docker Desktop (`>= 4 vCPUs`, `>= 8 GB RAM`)
- **Optional (Local Python):** Python `3.11+`, Java `17+` (for PySpark + Delta Lake 3.2.0), install via `pip install -r requirements.txt`

### Step 1 — Build the Isolated Spark + Delta Lake + ML Docker Container (`4 vCPU / 8 GB RAM`)
```powershell
docker build -f Dockerfile.spark -t airquality-spark:3.5.1 .
```
*(Both `Dockerfile.spark` and `code/lakehouse/Dockerfile.spark` are synchronized with pre-baked `delta-spark_2.12-3.2.0.jar`, `delta-storage-3.2.0.jar`, and `deltalake`.)*

### Step 2 — Run the PySpark Medallion Delta Lakehouse Pipeline (Bronze → Silver Delta → Gold Delta + Inline DQ + Data Diff)
```powershell
docker run --rm -m 8g --cpus 4 -p 4040:4040 -v "${PWD}:/workspace" -w /workspace airquality-spark:3.5.1 `
  python3 code/lakehouse/build_lakehouse_spark.py
```

#### Inspecting Spark Web UI (`http://localhost:4040`)
To keep Spark Web UI alive after pipeline completion, append `--keep-ui` (waits until `Ctrl + C`) or `--keep-ui-seconds 300` (auto-closes after 5 minutes):
```powershell
docker run --rm -it -m 8g --cpus 4 -p 4040:4040 -v "${PWD}:/workspace" -w /workspace airquality-spark:3.5.1 `
  python3 code/lakehouse/build_lakehouse_spark.py --keep-ui-seconds 300
```
Then open `http://localhost:4040` in your browser and inspect:
- **SQL / DataFrame tab:** Verify `BroadcastHashJoin` (`0` Shuffle Join) and `WholeStageCodegen` (`0` Python UDFs).
- **Stages tab:** Confirm `Spill (Memory)` and `Spill (Disk)` are empty (`0 Disk Spill` inside 8 GB RAM).
- **Environment tab:** Verify `DeltaSparkSessionExtension`, `DeltaCatalog`, `AQE = true`, and `Arrow = true`.
- **Jobs tab:** Confirm all Medallion Delta Lake jobs complete cleanly (`Succeeded`).

### Step 3 — Run Unified Streaming (`MERGE`) & Multi-Scale Storage Benchmarks (`1x / 10x / 50x`)
```powershell
# Watermarked Structured Streaming validation (6h Watermark, availableNow=True, DeltaTable.merge())
docker run --rm -m 8g --cpus 4 -v "${PWD}:/workspace" -w /workspace airquality-spark:3.5.1 `
  python3 code/lakehouse/spark_streaming_ingest.py --mode merge-silver

# Controlled Spark CSV vs. Spark Delta Lake storage benchmark (outputs storage_benchmark.csv)
docker run --rm -m 8g --cpus 4 -v "${PWD}:/workspace" -w /workspace airquality-spark:3.5.1 `
  python3 code/simulation/measure_storage.py
```

### Step 4 — Train Global ANN & Benchmark Six Forecasting Models (`seed = 42`)
```powershell
python code/training/train_global_ann.py --seed 42
python code/training/benchmark_baselines.py
```

### Step 5 — Run Workload Profiling, CloudSim Plus 8.5.7 & CLO5 Cost Analysis
```powershell
# 1. Profile 11 MAP tasks + Global ANN training inside 4-vCPU Docker
docker run --rm -m 8g --cpus 4 -v "${PWD}:/workspace" -w /workspace airquality-spark:3.5.1 `
  python3 work_load.py

# 2. Execute CloudSim Plus 8.5.7 (Java 25 + Maven container, 12 controlled scenarios)
python code/simulation/run_cloudsim_benchmark.py

# 3. Compute CLO5 cost comparison, 14-month storage lifecycle & sensitivity analysis (incl. priced GPU T4)
python code/simulation/analyze_cloud_costs.py
```

### Step 6 — Run Automated QA Verification (`pytest`)
```powershell
# Run all 8 core architectural test suites (47 test cases: Bronze, Silver/Gold Delta ACID & Time Travel, Streaming MERGE, Catalyst/DQ, Scaling, CloudSim)
python -m pytest tests/ -v
```
Execution proof (`47/47 PASS` in `105.81 s` inside `airquality-spark:3.5.1`) is saved in [output/pytest_execution_log.txt](output/pytest_execution_log.txt).

---

## 4. Authoritative Documentation (`docs/`)

| Document | Purpose |
| :--- | :--- |
| [docs/experimental_log.md](docs/experimental_log.md) | Verified `29/11/2026` experimental metrics across Lakehouse, 6-model ML, Multi-Horizon, Storage, and CloudSim |
| [docs/clo5_cloud_cost_tradeoff.md](docs/clo5_cloud_cost_tradeoff.md) | CLO5 cloud cost–performance trade-offs, Amdahl's Law analysis, FinOps governance, and GPU T4 sensitivity |
| [docs/cloudsim_benchmark.md](docs/cloudsim_benchmark.md) | CloudSim Plus 8.5.7 calibration methodology, VM specifications, and billing assumptions |
| [docs/ky_thuat_he_thong_giai_thich.md](docs/ky_thuat_he_thong_giai_thich.md) | Conceptual academic guide explaining all 30 core techniques used in the project (Vietnamese, non-code prose) |
| [docs/huong_dan_nhom_va_ban_do_code.md](docs/huong_dan_nhom_va_ban_do_code.md) | Team onboarding handbook, end-to-end file/line code map, per-member Q&A guide, and 15 locked metrics cheatsheet (Vietnamese) |
| [docs/context.md](docs/context.md) | Original course project specification and deliverables checklist |
| [docs/figures/](docs/figures/) | Publication-grade 300-DPI English charts (`29/11/2026` baseline: EDA, 11-province test evaluation, CloudSim 50x trade-off) |

---

## 5. Repository Layout

```text
Final_Project_Plan/
├── Dockerfile.spark                          # Unified Apache Spark 3.5.1 + Delta Lake 3.2.0 + deltalake + PyTorch CPU + LightGBM + h5py
├── requirements.txt                          # Local Python dependencies (non-Docker runs)
├── work_load.py                              # 4-vCPU Docker Delta workload profiler (11 MAP + Global ANN REDUCE)
├── code/
│   ├── crawl_data/                           # Bronze ingestion (CEM asyncio, Open-Meteo Archive, CDS ERA5 h5py streaming)
│   ├── lakehouse/                            # Pure Catalyst PySpark + Delta Lake 3.2.0 (delta_io.py, replaceWhere, Streaming MERGE)
│   ├── training/                             # Global ANN (direct 1..168h), 6-model benchmark, deltalake snapshot loader
│   └── simulation/                           # CloudSim Plus 8.5.7 Java simulator, Delta storage measurer, CLO5 & FinOps analyzer
├── lakehouse_storage/
│   ├── bronze/                               # Raw CEM monthly CSVs & watermarks (1.29 GB ERA5 .nc excluded from Git via .gitignore)
│   ├── silver/                               # Delta Lake 3.2.0 (_delta_log + Snappy Parquet: tedp_station, tedp_province, weather_province)
│   └── gold/                                 # Delta Lake Feature Store (global_ann_features, 70 cols) + feature_registry.json
├── output/
│   ├── global_ann_4y/                        # Trained Global ANN weights, metrics.json, baseline_comparison.csv
│   ├── cloudsim_benchmark/                   # Measured Delta profiles, storage_benchmark.csv, cost_comparison.csv, sensitivity_analysis.csv
│   ├── lakehouse_dq_report.txt               # Inline Spark Observation API DQ audit log (0 nulls, 0 negatives)
│   ├── lakehouse_verification_report.txt     # Spark vs. Pandas 59-column Data Diff log (max diff 2.29e-7)
│   └── pytest_execution_log.txt              # Verified automated pytest execution log (47/47 PASS)
├── tests/                                    # 8 core architectural pytest suites (47 test cases, incl. ACID & Time Travel)
└── docs/                                     # Synchronized experimental logs, CLO5 analysis & technique guide
```

---

## 6. Data Sources & Licensing
- **CEM / TEDP (Vietnam Pollution Control Department):** National Environmental Monitoring Portal — https://cem.gov.vn/
- **Open-Meteo Historical Weather API (ERA5 Reanalysis):** https://open-meteo.com/en/docs/historical-weather-api
- **Copernicus Climate Data Store (CDS) — ERA5 Single Levels (`boundary_layer_height`):** https://cds.climate.copernicus.eu/
- **National Standard Reference:** QCVN 05:2023/BTNMT (24h $\text{PM}_{2.5} \le 50\,\mu\text{g/m}^3$), MONRE Vietnam.
