# Experimental Log & Verified Benchmark Results

All experimental metrics below are extracted directly from the synchronized 11-province Medallion Lakehouse (`01/01/2024 00:00` – `30/06/2026 23:00`), Optuna-tuned Global ANN (`output/global_ann_4y/`), PySpark Data Diff & DQ Audit (`output/lakehouse_*.txt`), Permutation & Error Analysis (`output/permutation_importance/`, `output/validation_error_analysis/`), and CloudSim Plus 8.5.7 benchmark (`output/cloudsim_benchmark/`).

---

## 1. Dataset Scope, Lakehouse Integrity & Data Quality Audit

### 1.1. Medallion Lakehouse Inventory (1x Real Scale)
| Layer | Dataset / Artifact | Format & Partitioning | Time Window | Rows / Files | On-Disk Size (1x) |
| :--- | :--- | :--- | :--- | :--- | ---: |
| **Bronze (Air Quality)** | `tedp_raw_monthly/` | Monthly raw CSV checkpoints (28 stations, 14 provinces) | `2023-02-16` → `2026-11-07` | `474,286` raw rows (`47` files) | `112.13 MB` |
| **Bronze (ERA5 BLH)** | `era5_cds_blh/` | Raw ERA5 CDS reanalysis archive | `2023` – `2026` | `1` archive | `1,226.59 MB` |
| **Silver (Station)** | `silver/tedp_station/` | Snappy Parquet partitioned by `province_name` | `2023` – `2026` | `440,012` rows (`34` files) | `10.94 MB` |
| **Silver (Province AQ)** | `silver/tedp_province/` | Snappy Parquet (`INT64/TIMESTAMP_MICROS`, 1 file/province sorted) | `2024-01-01` → `2026-06-30` | `240,768` rows (`11` provinces × `21,888`h) | `7.33 MB` |
| **Silver (Weather)** | `silver/weather_province/` | Snappy Parquet (8 ERA5 hourly variables, 1 file/province sorted) | `2024-01-01` → `2026-06-30` | `240,768` rows (`11` files) | `7.48 MB` |
| **Gold (Feature Store)** | `gold/global_ann_features/` | Pure Catalyst Snappy Parquet (`70` cols, 1 file/province sorted) | `2024-01-02` → `2026-06-30` | `240,240` rows (`11` files) | `52.11 MB` |
| **Streaming (Realtime)** | `streaming/silver_province_realtime/` | Structured Streaming Parquet (`Watermark 6h`, `1h` tumbling window) | Demo validation | `5` finalized windows (`11` partitions) | `0.013 MB` |

### 1.2. Spatial Coverage: 11 Validated Provinces (17 Member Stations, Coverage >= 80%)
| # | Province | Node Code | Member Stations | Climate Region | Centroid (Lat, Lon) | Authentic PM2.5 Coverage |
| :---: | :--- | :--- | :---: | :--- | :---: | :---: |
| 1 | Da Nang | `PROV_DA_NANG` | 2 | South Central Coast | `15.8122, 108.3231` | `99.9%` |
| 2 | Bac Ninh | `PROV_BAC_NINH` | 1 | Red River Delta | `21.3015, 106.2260` | `99.8%` |
| 3 | Hung Yen | `PROV_HUNG_YEN` | 2 | Red River Delta | `20.5598, 106.2012` | `99.7%` |
| 4 | Ho Chi Minh City (HCM) | `PROV_HCM` | 4 | Southeast | `10.7633, 106.8421` | `99.4%` |
| 5 | Hanoi | `PROV_HA_NOI` | 2 | Red River Delta | `21.0042, 105.8183` | `99.4%` |
| 6 | Quang Ngai | `PROV_QUANG_NGAI` | 1 | South Central Coast | `15.1210, 108.8041` | `99.3%` |
| 7 | Lam Dong | `PROV_LAM_DONG` | 1 | Central Highlands | `11.9527, 108.4298` | `99.1%` |
| 8 | Tay Ninh | `PROV_TAY_NINH` | 1 | Southeast | `10.5391, 106.4045` | `98.2%` |
| 9 | Gia Lai | `PROV_GIA_LAI` | 1 | Central Highlands | `13.7851, 109.2198` | `98.1%` |
| 10 | Ninh Binh | `PROV_NINH_BINH` | 1 | Red River Delta | `20.5360, 105.9165` | `96.1%` |
| 11 | Hai Phong | `PROV_HAI_PHONG` | 1 | Red River Delta | `20.9381, 106.3357` | `84.8%` |

### 1.3. PySpark In-Flight DQ Audit & Bit-Parity Verification
- **Spark 3.5 `Observation` API Audit (`output/lakehouse_dq_report.txt`):** `240,240` Gold rows (`origin_time`: `2024-01-02 00:00` → `2026-06-29 23:00`; `target_time`: `2024-01-03 00:00` → `2026-06-30 23:00`), `0` nulls in label `y`, `264` expected boundary nulls in `pm25_lag48` (first 24h × 11 provinces), `0` nulls across all other 58 columns; `y` range `[0.44, 387.41]` (mean `54.87`); `blh_mean_24h` range `[62.5, 1599.79]` m; `rain_hours_24h` range `[0.0, 24.0]` h.
- **Parquet Layout Audit:** `11` partitions, `11` files (`1_file_per_part=True`), `sorted_asc=True` verified across `tedp_province`, `weather_province`, and `global_ann_features`.
- **Spark vs. Pandas Data Diff (`output/lakehouse_verification_report.txt`):** `59/59` columns PASSED (`0` failed) across all `240,240` rows with tolerance `< 1.0e-5`; overall maximum absolute error = **`2.2104e-06`** (on `pm25_std24`; all lag/weather columns `<= 5.46e-12`).
- **Chronological Modeling Split (`n_total_samples = 239,976` after dropping `264` `pm25_lag48` nulls):**
  - **Train (`70%`):** `167,981` samples (up to `2025-10-01 06:00:00`).
  - **Validation (`10%`):** `23,991` samples (`2025-10-01 07:00:00` → `2025-12-31 03:00:00`).
  - **Test (`20%`):** `48,004` samples (`2025-12-31 04:00:00` → `2026-06-30 23:00:00`).
- **Structured Streaming Validation (`output/streaming_ingest_report.json`):** `7` micro-batches processed with `6 hours` watermark and `1 hour` tumbling window; `1` late-arriving record accurately dropped by watermark; `5` finalized Parquet windows persisted with checkpointing.

---

## 2. Forecasting Model Performance & Baseline Comparison

### 2.1. Six-Model Benchmark at +24h Horizon (`output/global_ann_4y/baseline_comparison.csv`)
| Rank | Model | Family | Val RMSE | Test RMSE | Test MAE | Test $R^2$ | vs. Persistence (%) | Provinces Beating Persistence | Peak (>50) Recall (%) | Peak (>50) RMSE | Train Time (s) |
| :---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: | ---: |
| **1** | **Global ANN (Proposed)** | Residual MLP + Wrapped Huber | **24.7644** | **22.5322** | 15.9212 | **0.6518** | **+19.42%** | **10/11** | 88.10% | **26.8004** | 892.57 |
| 2 | Vanilla MLP (MSE, No Residual) | Deep Learning Baseline | 26.6490 | 22.6052 | 16.1340 | 0.6496 | +19.15% | 10/11 | 88.37% | 27.4460 | 57.85 |
| 3 | Random Forest (Bagging) | Tree Bagging | 27.1467 | 22.8389 | **15.8982** | 0.6423 | +18.32% | 10/11 | 85.79% | 28.4339 | 19.67 |
| 4 | LightGBM (GBDT) | GBDT | 26.4428 | 22.9137 | 15.9770 | 0.6399 | +18.05% | 10/11 | 85.41% | 28.5988 | 1.03 |
| 5 | Ridge Regression (L2) | Linear | 26.7480 | 23.5595 | 16.8917 | 0.6194 | +15.74% | 10/11 | **88.43%** | 28.1765 | 0.08 |
| 6 | Persistence 24h (Naive) | Naive Baseline | 31.2746 | 27.9611 | 18.7746 | 0.4638 | 0.00% | 0/11 | 77.68% | 33.9296 | 0.00 |

- **Authentic-Only Test Subset (`metrics.json`):** Global ANN achieves `RMSE = 22.57` vs. Persistence `27.95` (**`+19.25%`**, `MAE = 15.97`, `R² = 0.6424`).
- **Key Observation:** While tree ensembles (LightGBM, Random Forest) train faster, the proposed Global ANN achieves the best overall Test RMSE (`22.53`), highest $R^2$ (`0.6518`), and substantially lower severe-pollution Peak (`>50`) RMSE (`26.80` vs. `28.43–28.60` for tree models and `33.93` for Persistence) due to the Peak-Weighted Asymmetric Wrapped Huber loss (`huber_delta=25.0`, `peak_threshold=50.0`, `peak_alpha=0.10`, `peak_beta=0.30`).

### 2.2. Per-Province +24h Test Performance (`output/global_ann_4y/metrics.json`, `n_test = 4,364` per province)
| Province | Persistence RMSE | Global ANN RMSE | Global ANN MAE | Global ANN $R^2$ | RMSE Improvement (%) | Beats Baseline |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| **Bac Ninh** | 37.99 | **27.07** | 19.99 | 0.542 | **+28.75%** | Yes |
| **Hanoi** | 29.00 | **21.91** | 16.71 | 0.653 | **+24.45%** | Yes |
| **Hai Phong** | 35.28 | **26.93** | 18.82 | 0.587 | **+23.67%** | Yes |
| **Hung Yen** | 32.22 | **24.74** | 18.55 | 0.634 | **+23.21%** | Yes |
| **Ninh Binh** | 33.73 | **26.00** | 18.13 | 0.616 | **+22.93%** | Yes |
| **Lam Dong** | 34.18 | **27.28** | 18.74 | 0.546 | **+20.18%** | Yes |
| **Tay Ninh** | 17.40 | **14.93** | 10.71 | 0.497 | **+14.20%** | Yes |
| **Da Nang** | 15.35 | **14.03** | 10.73 | 0.561 | **+8.58%** | Yes |
| **Ho Chi Minh City** | 12.90 | **12.05** | 9.34 | 0.317 | **+6.59%** | Yes |
| **Gia Lai** | 16.65 | **15.71** | 12.05 | 0.468 | **+5.65%** | Yes |
| **Quang Ngai** | **27.16** | 28.24 | 21.36 | 0.539 | -3.98% | No |

- **Regional Insight:** Improvements are largest across the high-variance Northern Red River Delta industrial corridor (`+22.9%` to `+28.8%` in Bac Ninh, Hanoi, Hai Phong, Hung Yen, Ninh Binh), where meteorological cold-front and boundary-layer dynamics strongly govern $\text{PM}_{2.5}$ episodes. Quang Ngai is the sole province with slight negative relative gain (`-3.98%`) on the 2026 test window, motivating localized error analysis.

### 2.3. Telescoping Direct Multi-Horizon Evaluation: Days 1 to 7 (`+24h` to `+168h`)
| Horizon | Hours | Val RMSE | Test Persistence RMSE | Test Direct ANN RMSE | Test Direct MAE | Test Bias | Pearson $r$ | Test $R^2$ | RMSE Improvement (%) |
| :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Day 1 | `+24h` | 24.86 | 27.95 | **22.44** | 15.89 | +1.12 | 0.809 | 0.653 | **+19.70%** |
| Day 2 | `+48h` | 27.98 | 32.98 | **24.17** | 17.43 | +1.41 | 0.775 | 0.598 | **+26.73%** |
| Day 3 | `+72h` | 29.96 | 36.41 | **25.28** | 18.38 | +1.89 | 0.750 | 0.561 | **+30.58%** |
| Day 4 | `+96h` | 30.90 | 37.72 | **25.56** | 18.60 | +2.53 | 0.745 | 0.551 | **+32.24%** |
| Day 5 | `+120h` | 31.27 | 38.59 | **25.94** | 18.86 | +2.77 | 0.737 | 0.537 | **+32.79%** |
| Day 6 | `+144h` | 30.48 | 37.73 | **26.03** | 19.09 | +2.29 | 0.733 | 0.534 | **+31.00%** |
| Day 7 | `+168h` | 30.63 | 37.79 | **26.52** | 19.42 | +1.94 | 0.720 | 0.516 | **+29.83%** |
| **Mean (D1–D7)** | — | — | **35.60** | **25.13** | — | — | — | — | **+29.39%** |
| **Single-Origin 168h** | `1–168h` | — | **36.94** | **26.40** | 20.14 | — | — | — | **+28.51%** |

---

## 3. Feature Attribution & Error Stratification Analysis

### 3.1. Feature Group Importance
- **Gradient × Input Saliency (`metrics.json`):** Pollution lags & co-pollutants = **`71.22%`**, Weather & thermodynamics = **`19.83%`**, Time cycles & spatial coordinates = **`8.95%`**.
- **Group Permutation Importance (`output/permutation_importance/01_group_permutation_importance.csv`, Base Val RMSE = `23.12`):**

| Feature Group | # Features | Permuted Val RMSE | $\Delta$RMSE Mean | $\Delta$RMSE (%) |
| :--- | :---: | ---: | ---: | ---: |
| `pm25_lag0` (End-to-End Anchor + X) | 1 | 45.58 | +22.47 ± 0.12 | **+97.20%** |
| PM2.5 Historical Lags (in X) | 6 | 28.69 | +5.58 ± 0.04 | **+24.14%** |
| 24h Thermodynamics & Weather Dynamics | 7 | 26.87 | +3.75 ± 0.06 | **+16.22%** |
| Target-Hour Basic Meteorology (`t+24h`) | 7 | 26.72 | +3.60 ± 0.08 | **+15.59%** |
| Province Spatial Coordinates (Lat/Lon) | 2 | 24.64 | +1.53 ± 0.92 | **+6.61%** |
| Co-Pollutants (`PM10`, `AQI`) | 2 | 24.22 | +1.10 ± 0.04 | **+4.78%** |
| PM2.5 Rolling Mean & Std | 3 | 23.61 | +0.49 ± 0.02 | **+2.12%** |
| Temporal Harmonic Cycles | 5 | 23.52 | +0.40 ± 0.01 | **+1.75%** |

### 3.2. Error Stratification by PM2.5 Severity (`output/validation_error_analysis/03_error_by_pm25_level.csv`)
| PM2.5 Severity Band | Samples | Mean True PM2.5 | ANN RMSE | ANN MAE | Bias | Persistence RMSE | Improvement vs. Persistence | Under-prediction Rate (`e > 0`) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Low (`< 25`) | 8,505 | 17.03 | 16.11 | 12.08 | -11.12 | 23.96 | +32.77% | 12.15% |
| Moderate (`25–50`) | 16,924 | 37.08 | 14.68 | 10.66 | -5.07 | 22.13 | +33.65% | 38.25% |
| High (`50–100`) | 14,722 | 68.88 | 22.41 | 17.41 | +4.70 | 30.33 | +26.13% | 63.68% |
| Extreme Peak (`>= 100`) | 7,633 | 141.29 | 40.24 | 31.27 | +22.35 | 47.24 | +14.81% | 75.29% |

---

## 4. Storage, I/O & Multi-Scale CloudSim Plus 8.5.7 Benchmarks (CLO5)

### 4.1. Multi-Scale Storage & Query Latency Benchmark (11 Provinces, Query: Hanoi)
- **Spark Parquet vs. Spark CSV (`output/cloudsim_benchmark/storage_benchmark.csv`):**

| Scale | Rows | Format | Storage Size (MB) | ETL Runtime (s) | 1-Province Query Latency (ms) | Bytes Scanned (MB) | Scan Reduction vs. CSV |
| :---: | ---: | :--- | ---: | ---: | ---: | ---: | :---: |
| **1x** | 240,768 | Spark CSV | 87.57 | 1.44 | 772.41 | 87.57 | 1.0× |
| **1x** | 240,768 | **Spark Parquet** | **12.16** | 4.63 | **318.19** | **1.22** | **71.8×** |
| **10x** | 2,407,680 | Spark CSV | 875.74 | 5.31 | 4,244.72 | 875.74 | 1.0× |
| **10x** | 2,407,680 | **Spark Parquet** | **121.65** | **4.12** | **211.89** | **12.22** | **71.7×** |
| **50x** | 12,038,400 | Spark CSV | 4,378.72 | 58.72 | 21,082.90 | 4,378.72 | 1.0× |
| **50x** | 12,038,400 | **Spark Parquet** | **608.24** | **13.36** | **540.67** | **61.10** | **71.7×** |

- **Spark Parquet vs. Pandas CSV (`output/cloudsim_benchmark/spark_storage_benchmark.csv`):** At `50x` (`12.04M` rows), Spark Parquet reduces storage by **`90.02%`** (`3,723.38 MB` → `371.54 MB`), ETL runtime by **`20.0×`** (`48.81 s` → `2.44 s`), and 1-province query latency by **`238.5×`** (`32,066.78 ms` → `134.45 ms`).

### 4.2. Measured Process-Tree CPU Profile (`output/cloudsim_benchmark/workload_profile.csv`, 1x, 11 Provinces)
- **11 MAP Tasks (`MAP_01` – `MAP_11`, Spark Silver → Gold Parquet):** Wall time `3.12–5.35 s` per province; CPU time `3.44–9.86 s` per province; **total MAP CPU = `73.85 s` (`5.96%` of pipeline CPU)**; peak RSS `1,293–1,484 MB`.
- **1 REDUCE Task (`ANN_FULL_TRAIN`, Global ANN 52 epochs, best epoch 2):** Wall time `294.14 s`; **total REDUCE CPU = `1,164.43 s` (`94.04%` of pipeline CPU)**; peak RSS `1,712.6 MB`.

### 4.3. CloudSim Plus 8.5.7 Multi-Config Cost-Performance Matrix (`c2_core_factor = 1.0`, GCP `asia-southeast1`)
| Scale | Config | VM Allocation | Makespan (s) | Speedup | CPU Util (%) | Compute / Run (USD) | GCS Read I/O (GB/run) | Marginal Cost / Min Saved (USD) | Steady Monthly + 1 Run (USD) |
| :---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **1x** | 1 · Single CSV | `1 × e2-standard-2` | 665.8 | 1.00× | 92.98% | 0.013616 | 0.9633 | 0.00000 | 0.018609 |
| **1x** | 2 · Balanced Parquet | `3 × e2-standard-4` | 329.5 | 2.02× | 31.30% | 0.040480 | 0.0134 | 0.00479 | 0.045473 |
| **1x** | 3 · Max-Parallel Parquet | `11 × c2-standard-8` | 177.5 | 3.75× | 7.92% | 0.248992 | 0.0134 | 0.08230 | 0.253985 |
| **1x** | **4 · Elastic Parquet** | `3 → 1 × e2-standard-4` | **329.6** | **2.02×** | **76.18%** | **0.018400** | **0.0134** | **0.00085** | **0.023393** |
| **10x** | 1 · Single CSV | `1 × e2-standard-2` | 6,345.5 | 1.00× | 97.57% | 0.129740 | 9.6331 | 0.00000 | 0.179666 |
| **10x** | 2 · Balanced Parquet | `3 × e2-standard-4` | 3,010.9 | 2.11× | 34.27% | 0.369349 | 0.1344 | 0.00431 | 0.419275 |
| **10x** | 3 · Max-Parallel Parquet | `11 × c2-standard-8` | 1,498.6 | 4.23× | 9.39% | 2.096851 | 0.1344 | 0.06854 | 2.146777 |
| **10x** | **4 · Elastic Parquet** | `3 → 1 × e2-standard-4` | **3,010.9** | **2.11×** | **96.58%** | **0.131090** | **0.1344** | **0.00002** | **0.181016** |
| **50x** | 1 · Single CSV | `1 × e2-standard-2` | 31,604.5 | 1.00× | 97.95% | 0.646147 | 48.1659 | 0.00000 | 0.895779 |
| **50x** | 2 · Balanced Parquet | `3 × e2-standard-4` | 14,931.0 | 2.12× | 34.56% | 1.831659 | 0.6721 | 0.00427 | 2.081291 |
| **50x** | 3 · Max-Parallel Parquet | `11 × c2-standard-8` | 7,370.8 | 4.29× | 9.55% | 10.310800 | 0.6721 | 0.06729 | 10.560432 |
| **50x** | **4 · Elastic Parquet** | `3 → 1 × e2-standard-4` | **14,931.1** | **2.12×** | **98.86%** | **0.640238** | **0.6721** | **-0.00002** | **0.889870** |

### 4.4. Sensitivity Analysis (`c2_core_factor = 1.3` for Cascade Lake / AVX-512)
| Scale | `max_parallel` (`c2 = 1.0`) | `max_parallel` (`c2 = 1.3`) | Cost Ratio vs. `elastic` (`c2 = 1.0`) |
| :---: | :--- | :--- | :--- |
| **1x** | 177.5 s · `$0.248992` (3.75×) | **143.5 s** · `$0.201432` (4.64×) | Still **10.95×** more expensive than `elastic` (`$0.018400`) |
| **10x** | 1,498.6 s · `$2.096851` (4.23×) | **1,159.8 s** · `$1.622647` (5.47×) | Still **12.38×** more expensive than `elastic` (`$0.131090`) |
| **50x** | 7,370.8 s · `$10.310800` (4.29×) | **5,677.1 s** · `$7.942576` (5.57×) | Still **12.41×** more expensive than `elastic` (`$0.640238`) |

### 4.5. 14-Month Tiered Storage Lifecycle & Streaming Cost Trade-offs
- **14-Month Tiered Storage (`storage_lifecycle.csv`):** Bronze (`1.404 GB × scale`) in Nearline (`$0.010/GB/mo`, Month 1) → Archive (`$0.0025/GB/mo`, Months 2–14) + Silver/Gold (`0.074 GB × scale`) in Hot Standard (`$0.020/GB/mo`) yields total 14-month storage cost of **`$0.0804` (`1x`)**, **`$0.8043` (`10x`)**, and **`$4.0212` (`50x`)** (reducing Bronze unit cost by `4×` after Month 1).
- **Streaming Velocity Cost Trade-off (`spark_streaming_ingest.py`):**
  - **B1 — Always-On 24/7 (`1 × e2-medium`, 720h/mo):** `~$26.50/month` (sub-minute latency, high idle baseline).
  - **B2 — Scheduled `trigger(availableNow=True)` (`1 × e2-standard-2`, hourly cron ~2 min/run = ~24h/mo):** **`~$1.77/month`** (**`~93%` cost reduction**) while preserving full 6-hour watermark late-data semantics and checkpoint state recovery.
