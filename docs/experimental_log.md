# Experimental Log & Verified Benchmark Results (Milestone: 29/11/2026)

All experimental metrics below are verified against the synchronized 11-province Medallion Lakehouse (`01/01/2024 00:00` – `30/06/2026 23:00`, target in **µg/m³**), the trained Global ANN (`output/global_ann_4y/metrics.json`, `baseline_comparison.csv`), PySpark Inline DQ & Data Diff logs (`output/lakehouse_dq_report.txt`, `output/lakehouse_verification_report.txt`), and CloudSim Plus 8.5.7 benchmarks (`output/cloudsim_benchmark/*.csv`, updated 30/11/2026 with accurate GCP `asia-southeast1` GPU T4 pricing).

---

## 1. Dataset Scope, Lakehouse Integrity & Data Quality Audit

### 1.1. Medallion Lakehouse Inventory (`1x` Real Scale)

| Layer | Dataset / Artifact | Format & Partitioning | Time Window | Rows / Files | On-Disk Size (`1x`) |
| :--- | :--- | :--- | :--- | :--- | ---: |
| **Bronze (Air Quality)** | `bronze/tedp_raw_monthly/` | Monthly raw CSV checkpoints (`asyncio` + per-station watermark) | `2024-01-01` → `2026-06-30` | `391,805` raw rows | `117.57 MB` |
| **Bronze (ERA5 BLH)** | `bronze/era5_cds_blh/` | Copernicus CDS ERA5 NetCDF4 archive (`h5py` streaming, Peak RSS `249.62 MB`) | `2024-01` → `2024-06` backfill | `1` archive (`48,048` BLH rows) | `1,286.17 MB` |
| **Silver (Station)** | `silver/tedp_station/` | Snappy Parquet partitioned by `province_name` | `2024-01-01` → `2026-06-30` | `373,554` rows × `32` cols | `10.94 MB` |
| **Silver (Province AQ)** | `silver/tedp_province/` | Snappy Parquet (`TIMESTAMP_MICROS`, 1 sorted file/province) | `2024-01-01` → `2026-06-30` | `240,768` rows × `34` cols (`11` files) | `7.33 MB` |
| **Silver (Weather)** | `silver/weather_province/` | Snappy Parquet (8 ERA5 vars: 80% Open-Meteo + 20% CDS BLH) | `2024-01-01` → `2026-06-30` | `240,768` rows × `19` cols (`11` files) | `7.48 MB` |
| **Gold (Feature Store)** | `gold/global_ann_features/` | Pure Catalyst Snappy Parquet (`70` cols, `58` features, 1 file/province) | `2024-01-03` → `2026-06-30` | `240,240` rows (`11` files) | `54.22 MB` |
| **Streaming (Realtime)** | `streaming/silver_province_realtime/` | Structured Streaming Parquet (`Watermark 6h`, `1h` tumbling window) | Validation run | `1,000` windows (`1,001` rows) | `94.45 KB` checkpoint |

### 1.2. PySpark In-Flight DQ Audit & Numerical Parity (`29/11/2026`)
- **Inline Spark 3.5 `Observation` API Audit (`output/lakehouse_dq_report.txt`):**
  - `silver/tedp_province`: `240,768` rows, `0` key nulls, `0` float nulls/NaNs, `0` negative PM2.5 rows, `4,489` imputed rows (`1.86%`), PM2.5 range `[0.22, 337.41]` µg/m³ (mean **`28.79`** µg/m³).
  - `silver/weather_province`: `240,768` rows, `0` key nulls, `0` weather nulls, Temperature `[6.45, 41.75]` °C, BLH `[10.0, 3,030.0]` m.
  - `gold/global_ann_features`: `240,240` rows (`origin_time`: `2024-01-02 00:00` → `2026-06-29 23:00`; `target_time`: `2024-01-03 00:00` → `2026-06-30 23:00`), `0` nulls in label `y`, `264` expected edge nulls in `pm25_lag48` (first 24h × 11 provinces), `0` nulls across all other 58 columns; `y` range `[0.22, 337.41]` µg/m³ (mean `28.77` µg/m³).
- **Parquet Physical Layout Audit:** `11` partitions, `11` files (`1_file_per_part=True`), `sorted_asc=True` verified across `tedp_province`, `weather_province`, and `global_ann_features`.
- **Spark vs. Pandas Reference Data Diff (`output/lakehouse_verification_report.txt`):** `59 / 59` columns PASSED (`0` failed) across all `240,240` rows under tolerance `< 1.0e-5`; overall maximum absolute error = **`2.2104e-06`** (on `pm25_std24`; lag and meteorological columns `<= 5.46e-12`).
- **Incremental vs. Full Rebuild Parity (`gold_rebuild_benchmark.csv`):** Single-province Hanoi 24h delta (`4.205 s`, **`3.49×`**) and 7-day delta (`3.636 s`, **`4.03×`**) vs. Full Rebuild (`14.663 s`), reducing disk writes by **`-90.7%`** (`54.22 MB → 5.03 MB`) with exact numerical parity (`atol = 1e-9`).
- **Structured Streaming (`streaming_benchmark.csv`):** `1,001` rows in `9.568 s` (**`104.62` rows/s**), `1` late record (`>6h` watermark) accurately dropped, **`0` duplicates** after simulated crash-restart (`0.331 s` recovery).

---

## 2. Multi-Horizon Forecasting Results (`µg/m³`, `seed = 42`)

Chronological `70 / 10 / 20` split on `239,976` clean modeling samples (`39` clean features loaded via PyArrow Projection Pushdown `50 / 70` cols): Train `167,981` (through `2025-10-01 06:00`), Val `23,991` (through `2025-12-31 03:00`), Test `48,004` (`01/2026 – 06/2026`).

### 2.1. Six-Model Benchmark at `+24h` (`output/global_ann_4y/baseline_comparison.csv`)

| Rank | Model | Family | Val RMSE | Test RMSE | Test MAE | Test $R^2$ | vs. Persistence | Provinces Won | Peak `>50` Recall | Peak RMSE | Train (s) |
| :---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: | ---: |
| **1** | **Global ANN (Proposed)** | Residual MLP + Asymmetric Huber | **16.73** | **14.28** | 9.03 | **0.6131** | **+18.76%** | **10/11** | **62.66%** | **28.59** | 232.04 |
| 2 | Random Forest (Bagging) | Tree Bagging | 17.59 | 14.29 | **8.92** | 0.6123 | +18.67% | 10/11 | 55.40% | 30.06 | 20.41 |
| 3 | LightGBM (GBDT) | GBDT | 17.24 | 14.37 | 8.96 | 0.6081 | +18.24% | 10/11 | 54.47% | 30.45 | 1.11 |
| 4 | Vanilla MLP (MSE) | Deep Learning Baseline | 17.87 | 14.71 | 9.39 | 0.5893 | +16.29% | 9/11 | 54.65% | 30.70 | 34.05 |
| 5 | Ridge Regression (L2) | Linear | 17.58 | 14.74 | 9.51 | 0.5879 | +16.15% | 9/11 | 56.06% | 29.69 | 0.06 |
| 6 | Persistence 24h (Naive) | Naive Baseline | 20.66 | 17.58 | 10.72 | 0.4138 | 0.00% | 0/11 | 63.04% | 33.16 | 0.00 |

- **Authentic-Only Test Subset (`test_authentic`):** Global ANN `RMSE = 14.32 µg/m³` vs. Persistence `17.59 µg/m³` (**`+18.61%`**, `MAE = 9.05`, `R² = 0.6021`).
- **Gradient × Input Feature Group Saliency:** Pollutant lags & co-pollutants **`70.06%`**, Weather & thermodynamics **`21.37%`**, Cyclic time & spatial coordinates **`8.57%`**.

### 2.2. Per-Province `+24h` Test Performance (`n_test = 4,364` per province)

| Province | Persistence RMSE | Global ANN RMSE | Global ANN MAE | Global ANN $R^2$ | RMSE Improvement | Beats Baseline |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| **Bac Ninh** | 23.86 | **17.32** | 11.52 | 0.502 | **+27.39%** | Yes |
| **Hanoi** | 18.41 | **14.04** | 10.11 | 0.653 | **+23.73%** | Yes |
| **Ninh Binh** | 22.59 | **17.61** | 10.65 | 0.538 | **+22.04%** | Yes |
| **Hung Yen** | 20.54 | **16.06** | 10.89 | 0.636 | **+21.79%** | Yes |
| **Hai Phong** | 23.85 | **19.01** | 11.25 | 0.498 | **+20.28%** | Yes |
| **Lam Dong** | 20.58 | **16.65** | 10.53 | 0.537 | **+19.08%** | Yes |
| **Tay Ninh** | 9.33 | **8.05** | 5.48 | 0.452 | **+13.75%** | Yes |
| **Da Nang** | 8.30 | **7.67** | 5.68 | 0.522 | **+7.52%** | Yes |
| **Ho Chi Minh City** | 6.57 | **6.17** | 4.70 | 0.304 | **+6.09%** | Yes |
| **Gia Lai** | 8.44 | **8.01** | 6.11 | 0.464 | **+5.16%** | Yes |
| **Quang Ngai** | **17.19** | 17.69 | 12.40 | 0.501 | -2.93% | No |

### 2.3. Direct Multi-Horizon Evaluation: Days 1–7 (`+24h` to `+168h`)
- **Days 1 → 5 → 7 Direct ANN RMSE:** `14.26 (+18.88%)` → `15.26 (+25.59%)` → `16.03 (+29.80%)` → `16.21 (+32.07%)` → **`16.50 (+32.69%)`** → `16.44 (+31.44%)` → `16.75 (+29.84%)` µg/m³.
- **Mean (Days 1–7):** `15.92 µg/m³` vs. Persistence `22.45 µg/m³`.
- **Single-Origin 168h Trajectory:** **`15.56 µg/m³`** (`MAE = 11.50`) vs. Persistence `20.98 µg/m³` (**`+25.82%`**).

---

## 3. Storage, Workload Profiling & CloudSim Plus 8.5.7 Benchmarks (CLO5)

### 3.1. Controlled Spark Storage Benchmark (`output/cloudsim_benchmark/storage_benchmark.csv`, Hanoi Filter)

| Scale | Rows | Format | Disk Size (MB) | ETL Write (s) | 1-Province Scan (MB) | 1-Province Query (ms) | Parquet Advantage |
| :---: | ---: | :--- | ---: | ---: | ---: | ---: | :--- |
| `1x` | 240,768 | Spark CSV / **Parquet** | 87.67 / **12.16** | 1.52 / 4.37 | 87.67 / **1.22** | 803.8 / **292.3** | `7.21×` smaller · `-71.9×` scan · `2.75×` faster |
| `10x` | 2,407,680 | Spark CSV / **Parquet** | 876.66 / **121.65** | 5.20 / **3.97** | 876.66 / **12.22** | 4,188.4 / **209.3** | `7.21×` smaller · `-71.7×` scan · `20.0×` faster |
| **`50x`** | 12,038,400 | Spark CSV / **Parquet** | 4,383.31 / **608.24** | 25.07 / **12.79** | 4,383.31 / **61.10** | 21,401.5 / **534.6** | **`7.21×` smaller · `-71.7×` scan · `40.0×` faster** |

*(Auxiliary Pandas CSV vs. Spark Parquet comparison in `spark_storage_benchmark.csv`: at `50x`, Spark Parquet reduces storage `90.02%` (`3,723.38 → 371.54 MB`) and query latency `238.5×` (`32,066.8 → 134.5 ms`).)*

### 3.2. 4-vCPU Docker Workload Profile (`output/cloudsim_benchmark/workload_profile.csv`)
- **11 MAP Tasks (`Silver → Gold`):** Total wall-time = **`30.91 s`** (`9.8%`), total CPU = `55.92 s` (`4.72%`), Peak RSS `1,364–1,518 MB`.
- **1 REDUCE Task (`Global ANN Full Train`, 52 epochs, best epoch 2):** Wall-time = **`285.04 s`** (`90.2%`), total CPU = `1,129.38 s` (`95.28%`), Peak RSS `1,856 MB`.
- **Auxiliary Cleansing (`Bronze → Silver`, `bronze_to_silver_profile.csv`):** Wall-time = `29.99 s`, CPU = `110.34 s`, Peak RSS `2,120 MB`.

### 3.3. Controlled 12-Scenario CloudSim Plus 8.5.7 Matrix (`cost_comparison.csv`, Uniform `e2-standard-4` + Parquet, `asia-southeast1`)

| Scale | Config | VMs *(ETL RAM)* | Makespan | Speedup | $\eta_{\text{vCPU}}$ | Compute (USD) | All-in *(+Disk/Ops)* | Marginal / Min |
| :---: | :--- | :---: | ---: | :---: | :---: | ---: | ---: | ---: |
| `1x` | 1 · Single | `1` *(16 GB)* | 349.8 s | 1.00× | 84.69% | `$0.014311` | `$0.014758` | `$0.00000` |
| `1x` | 2 · Balanced | `3` *(48 GB)* | 327.8 s | 1.07× | 30.12% | `$0.040235` | `$0.041478` | `$0.07094` |
| `1x` | 3 · Max-Parallel | `11` *(176 GB)* | 318.7 s | 1.10× | 8.45% | `$0.143479` | `$0.147893` | `$0.67926` |
| `1x` | **4 · Elastic** | **`3 → 1`** *(48 GB)* | **328.0 s** | **1.07×** | **72.07%** | **`$0.018359`** | **`$0.018931`** | **`$0.01113`** |
| `10x` | 1 · Single | `1` *(16 GB)* | 3,195.1 s | 1.00× | 92.74% | `$0.130681` | `$0.134702` | `$0.00000` |
| `10x` | 2 · Balanced | `3` *(48 GB)* | 2,994.9 s | 1.07× | 32.98% | `$0.367509` | `$0.378803` | `$0.07096` |
| `10x` | 3 · Max-Parallel | `11` *(176 GB)* | 2,911.9 s | 1.10× | 9.25% | `$1.310203` | `$1.350447` | `$0.68190` |
| `10x` | **4 · Elastic** | **`3 → 1`** *(48 GB)* | **2,995.0 s** | **1.07×** | **90.93%** | **`$0.133339`** | **`$0.137442`** | **`$0.00080`** |
| **`50x`** | 1 · Single | `1` *(16 GB)* | 15,849.0 s | 1.00× | 93.48% | `$0.648089` | `$0.668000` | `$0.00000` |
| **`50x`** | 2 · Balanced | `3` *(48 GB)* | 14,851.2 s | 1.07× | 33.25% | `$1.821845` | `$1.877802` | `$0.07058` |
| **`50x`** | 3 · Max-Parallel | `11` *(176 GB)* | 14,437.6 s | 1.10× | 9.33% | `$6.493892` | `$6.693329` | `$0.67770` |
| **`50x`** | **4 · Elastic** | **`3 → 1`** *(48 GB)* | **14,851.3 s** | **1.07×** | **93.04%** | **`$0.651196`** | **`$0.671202`** | **`$0.00019`** |

### 3.4. `50x` Sensitivity Analysis (`sensitivity_analysis.csv`, Updated GPU T4 Pricing)

| `50x` Sensitivity Scenario | VM 0 / Worker Rate | Single (s) | Elastic (s) | Speedup | Single Cost | Elastic Cost | Delta vs. Single | Savings vs. Balanced |
| :--- | :---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: |
| `boot_0s_prewarmed` | `$0.1472 / $0.1472` | 15,818.6 | 14,820.9 | 1.067× | `$0.6468` | `$0.6474` | `+0.09%` | `-64.39%` |
| `boot_30s_baseline` | `$0.1472 / $0.1472` | 15,848.6 | 14,850.9 | 1.067× | `$0.6480` | `$0.6511` | `+0.47%` | `-64.26%` |
| `boot_60s_cold_start` | `$0.1472 / $0.1472` | 15,878.6 | 14,880.9 | 1.067× | `$0.6493` | `$0.6548` | `+0.85%` | `-64.13%` |
| `cross_zone_network_upper` | `$0.1472 / $0.1472` | 15,848.6 | 14,850.9 | 1.067× | `$0.6480` | `$0.6770` | `+4.46%` | `-63.36%` |
| `ann_5x_faster_cpu_algorithmic` | `$0.1472 / $0.1472` | 4,447.1 | 3,449.4 | **1.289×** | `$0.1819` | `$0.1849` | `+1.69%` | `-56.30%` |
| **`ann_10x_faster_gpu_t4_priced`** | **`$0.6540 / $0.1472`** | 3,021.9 | **2,024.2** | **1.493×** | `$0.5490` | **`$0.4117`** | **`-25.00%`** | **`-22.82%`** |

- **14-Month Multi-Tier Storage (`storage_lifecycle.csv`):** `$0.0804` (`1x`), `$0.8043` (`10x`), `$4.0213` (`50x`).
- **Scheduled Streaming FinOps:** `trigger(availableNow=True)` costs `~$1.77/month` (`~93%` cheaper than a 24/7 VM at `~$26.50/month`).
