> **[Archival / Earlier-Iteration Note]** This document was authored during an earlier development iteration (some figures or early I_PM2.5 / 25,512h / 49-feature references may reflect pre-freeze milestones). For the verified **29/11/2026 final metrics (µg/m³, 240,768 Silver rows, Global ANN RMSE = 14.28 µg/m³, and CloudSim Plus 8.5.7 CLO5 results)**, refer to [README.md](../README.md), [docs/experimental_log.md](experimental_log.md), [docs/clo5_cloud_cost_tradeoff.md](clo5_cloud_cost_tradeoff.md), and [docs/ky_thuat_he_thong_giai_thich.md](ky_thuat_he_thong_giai_thich.md).

# HƯỚNG DẪN TỔNG QUAN PIPELINE DỰ ÁN (TỪ A ĐẾN Z)

Tài liệu này giải thích ngắn gọn, trực quan để bất kỳ thành viên nào trong nhóm hoặc giảng viên chấm bài đọc qua cũng nắm được ngay:
1. Dự án này giải quyết bài toán gì?
2. Dữ liệu đi từ đâu đến đâu (Input -> Output) qua kiến trúc Medallion Lakehouse?
3. Mỗi file code đóng vai trò như thế nào trong một bức tranh tổng thể?

---

## 1. DỰ ÁN NÀY LÀM GÌ? (Ý TƯỞNG CỐT LÕI)

* **Bài toán:** Bụi mịn PM2.5 rất nguy hiểm cho sức khỏe. Nhưng các ứng dụng thời tiết hiện nay hầu như chỉ báo *"bây giờ bụi đang ở mức bao nhiêu"* (quá khứ và hiện tại), **chứ không báo được ngày mai bụi sẽ tăng hay giảm**.
* **Giải pháp của nhóm:** Xây dựng một hệ thống Big Data Medallion Lakehouse hoàn chỉnh:
  1. **Ingestion:** Thu thập dữ liệu quan trắc ô nhiễm thực tế từ cổng quốc gia (CEM/TEDP) gần 3 năm và dữ liệu khí tượng tái phân tích Open-Meteo ERA5.
  2. **PySpark Medallion Lakehouse:** Làm sạch, đồng bộ lưới giờ 11 tỉnh và trích xuất bộ đặc trưng vật lý khí quyển bằng **100% Apache Spark 3.5.1 Pure Catalyst Window Functions** (không UDF, không Pandas trong ETL core), lưu trữ Parquet nén Snappy phân vùng theo tỉnh.
  3. **Deep Learning (`Global ANN — Residual MLP + Direct Multi-Horizon`):** Lọc đa cộng tuyến còn **39 đặc trưng sạch** (kèm 6 tích phân quỹ đạo thời tiết 24h), khử nối thẳng dài (`> 6h`) bằng **Met-Diurnal Imputation**, và huấn luyện mạng Residual MLP (`64×3`, `dropout=0.20`, `station_embedding=8`) với **Peak-Weighted Asymmetric Wrapped Huber Loss (`station_year`)** trên toàn mạng lưới 11 tỉnh thành (cải thiện **`+18,54%`** RMSE tại `+24h` và lên tới **`+31,80%`** tại `+168h`, vượt trội trên cả **`11/11` tỉnh**).
  4. **Serving & Forecasting:** Dự báo đa tầm nhìn trực tiếp **1 → 168 giờ (`Direct_MultiHorizon_1_to_168h`)** cho cả 11 tỉnh chỉ với 1 lệnh `--all-provinces`, không cần cuốn chiếu đệ quy.
  5. **CloudSim Infrastructure:** Đo tải CPU thực tế của Process Tree PySpark và mô phỏng hiệu năng, Makespan, chi phí thuê máy ảo trên môi trường Cloud (AWS/GCP).

---

## 2. BỨC TRANH TỔNG THỂ: DỮ LIỆU ĐI QUA KIẾN TRÚC MEDALLION LAKEHOUSE

Hệ thống được tổ chức theo kiến trúc **Medallion Lakehouse 3 tầng (Bronze -> Silver -> Gold -> Serving)**:

```mermaid
flowchart TD
    subgraph Nguon_Du_Lieu ["1. NGUỒN DỮ LIỆU (DATA SOURCES)"]
        A1["API Cục Kiểm soát ô nhiễm môi trường (CEM/TEDP)"]
        A2["API Khí tượng Open-Meteo ERA5 (Archive & Forecast)"]
    end

    subgraph Tang_Bronze ["2. TẦNG BRONZE (RAW CSV STORAGE)"]
        B1["tedp_raw_monthly/*.csv - Checkpoint dữ liệu thô từng tháng"]
        B2["tedp_aqi_pm25_hourly.csv - Kho thô tổng hợp 474.286 dòng"]
    end

    subgraph Tang_Silver ["3. TẦNG SILVER (PYSPARK CLEANED & PARTITIONED PARQUET)"]
        C1["lakehouse_storage/silver/tedp_station/ - Sạch cấp trạm (lọc QCVN 05:2023)"]
        C2["lakehouse_storage/silver/tedp_province/ - Sạch cấp tỉnh (240.768 dòng = 11 tỉnh x 21.888 giờ, 01/2024–06/2026)"]
        C3["lakehouse_storage/silver/weather_province/ - 8 biến khí tượng ERA5 khớp 100% thời gian"]
    end

    subgraph Tang_Gold ["4. TẦNG GOLD (ATMOSPHERIC FEATURE STORE PARQUET — 70 CỘT CATALYST)"]
        D1["lakehouse_storage/gold/global_ann_features/ - 240.240 dòng x 70 cột (Snappy INT64 TIMESTAMP_MICROS, 1 file/tỉnh đã sắp xếp)"]
    end

    subgraph Serving_Simulation ["5. SERVING & CLOUDSIM INFRASTRUCTURE"]
        E1["train_global_ann.py -> output/global_ann_4y/best_ann_model.pt (Residual MLP + Direct Multi-Horizon)"]
        E3["du_bao.py --all-provinces -> data_test/du_bao/*.csv (Dự báo trực tiếp 1..168h cho 11 tỉnh)"]
        E4["work_load.py & code/simulation/* -> CloudSim Plus 8.5.7 & Chi phí GCP (9 tỉnh lõi)"]
    end

    A1 -->|"test2.py"| B1 --> B2
    B2 -->|"spark_preprocess_tedp.py"| C1
    C1 -->|"spark_sync_province.py"| C2
    A2 -->|"fetch_openmeteo_weather.py"| C3
    C2 & C3 -->|"spark_feature_engineering.py"| D1
    D1 -->|"PyTorch Training"| E1
    E1 & C2 & C3 -->|"7-Day June 2026 Inference"| E3
    C1 & C2 & C3 & D1 -->|"Process Tree CPU Profiling"| E4
```

---

## 3. GIẢI THÍCH CHI TIẾT CÁC BƯỚC THỰC THI END-TO-END

### BƯỚC 1: Thu thập dữ liệu thô về tầng Bronze
* **File code:** [`code/crawl_data/test2.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/crawl_data/test2.py)
* **Nhiệm vụ:**
  * Cào lịch sử quan trắc từ cổng CEM/TEDP cho 28 trạm trên toàn quốc.
  * Phân chia lưu trữ theo từng tháng (`tedp_raw_monthly/tedp_YYYY-MM.csv`). Tự động phát hiện tháng cũ để bỏ qua, chỉ tải bổ sung dữ liệu mới nhất.
* **Đầu ra Bronze:** [`lakehouse_storage/bronze/tedp_aqi_pm25_hourly.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/lakehouse_storage/bronze/tedp_aqi_pm25_hourly.csv) (474.286 dòng thô).

---

### BƯỚC 2: Xử lý dữ liệu lớn bằng PySpark Medallion Lakehouse
* **File điều phối tổng:** [`code/lakehouse/build_lakehouse_spark.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/lakehouse/build_lakehouse_spark.py)
* **Quy trình 3 tầng bên trong:**
  1. **Bronze -> Silver Station ([`spark_preprocess_tedp.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/lakehouse/spark_preprocess_tedp.py)):**
     * Lọc ngưỡng vật lý QCVN 05:2023 (PM2.5: 0–500, PM10: 0–600, AQI: 0–500).
     * Nội suy tuyến tính Catalyst Window `limit=3` cho các gap ngắn; đánh dấu `median_filled` cho gap dài.
     * Xuất Parquet nén Snappy phân vùng theo `province_name` tại `lakehouse_storage/silver/tedp_station/` (440.012 dòng).
  2. **Silver Station -> Silver Province & Weather ([`spark_sync_province.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/lakehouse/spark_sync_province.py)):**
     * Lọc giữ 11 tỉnh đạt độ phủ đo thật >= 80% (17 trạm thành viên); dùng **`F.broadcast(members_meta)`** (Broadcast Hash Join không shuffle) khi ghép lưới `21.888` giờ (`01/01/2024 00:00` → `30/06/2026 23:00`).
     * Gom biểu thức cửa sổ nội suy hai chiều vào `.select(...)` và ghi qua **`repartition("province_name").sortWithinPartitions("province_name", "datetime")`** kèm **`TIMESTAMP_MICROS` (`INT64`)** để chống *Small Files* (`1` file Snappy/tỉnh) và bật **Parquet Row-Group Min/Max Data Skipping** theo thời gian.
     * Gắn **Spark 3.5 `Observation` API** (`df.observe(...)`) thu thập chỉ số chất lượng dữ liệu In-Flight (0 lượt `.count()` phụ), xuất Parquet phân vùng tại `lakehouse_storage/silver/tedp_province/` (`240.768` dòng) và `lakehouse_storage/silver/weather_province/`.
  3. **Silver Province -> Gold Catalyst Features ([`spark_feature_engineering.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/lakehouse/spark_feature_engineering.py)):**
     * Thực hiện phép Inner Join giữa TEDP và Khí tượng theo `(province_name, datetime)`.
     * Tính sẵn toàn bộ **49 đặc trưng gốc + 9 đặc trưng mở rộng** (`blh_mean_24h`, `blh_min_24h`, `wind_mean_24h`, `vent_mean_24h`, `rh_mean_24h`, `rain_hours_24h`, `pm25_lag48`, `day_of_year_sin`, `day_of_year_cos`) và nhãn mục tiêu `y` bằng **100% Pure Catalyst Window (0 UDF, 0 tính bù Pandas ở `train_global_ann.py`)**.
     * Ghi qua `repartition("province_name").sortWithinPartitions("province_name", "target_time")` kèm `Observation` API, xuất `lakehouse_storage/gold/global_ann_features/` (`240.240` dòng × `70` cột), đồng thời xuất báo cáo kiểm toán In-Flight [`output/lakehouse_dq_report.txt`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/lakehouse_dq_report.txt) / `.json` và kiểm định **Data Diff 59/59 cột** (`max_abs_diff = 2.21e-6 < 1e-5`) tại [`output/lakehouse_verification_report.txt`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/lakehouse_verification_report.txt).

---

### BƯỚC 3: Đồng bộ dữ liệu khí tượng lịch sử Open-Meteo ERA5
* **File code:** [`code/crawl_data/fetch_openmeteo_weather.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/crawl_data/fetch_openmeteo_weather.py)
* **Nhiệm vụ:**
  * Tải 8 biến thời tiết bề mặt và đối lưu (nhiệt độ, độ ẩm, điểm sương, áp suất, mưa, tốc độ gió, hướng gió, chiều cao lớp biên khí quyển BLH).
  * Đồng bộ chính xác theo từng giờ và tọa độ trọng tâm của 11 tỉnh thành.

---

### BƯỚC 4: Huấn luyện Global ANN (39 đặc trưng + Direct Multi-Horizon) và Dự báo 168 giờ cho 11 tỉnh
* **Huấn luyện mô hình:** [`code/training/train_global_ann.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/training/train_global_ann.py)
  * Đọc trực tiếp tầng Gold Parquet (`280.104` dòng → `279.576` mẫu sạch), khử khoảng nối thẳng dài (`> 6h`) bằng **Met-Diurnal Imputation**, chia **70% Train / 10% Val / 20% Test** theo trục thời gian.
  * Huấn luyện **Global ANN** (Residual MLP `64×3`, `dropout=0.20`, `station_embedding=8`) với **Peak-Weighted Asymmetric Wrapped Huber Loss (`station_year`)** cho `+24h` (`Test RMSE = 17.14`, `+18.54%`, vượt Baseline `11/11` tỉnh) và Pha 2B **Telescoping Direct Multi-Horizon** cho Ngày 1..7 (`+24h .. +168h`, cải thiện tới `+31.80%` ở `+168h`).
  * Lưu checkpoint tại `output/global_ann_4y/best_ann_model.pt`, báo cáo `metrics.json`, `predictions.csv`, bảng đóng góp đặc trưng và `plots/learning_curve.png`.
* **Suy luận dự báo đa tầm nhìn trực tiếp 1 → 168 giờ:** [`code/training/du_bao.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/training/du_bao.py)
  * Đọc trực tiếp từ tầng Silver Parquet (`silver/tedp_province` và `silver/weather_province`), chạy suy luận **Direct Multi-Horizon (`Direct_MultiHorizon_1_to_168h`)** trên 7 ngày (`168` giờ) mà không cuốn chiếu đệ quy.
  * Hỗ trợ xuất đồng loạt cả 11 tỉnh bằng cờ `--all-provinces` ra `data_test/du_bao/<ten_tinh>.csv` (`168` mốc giờ/tỉnh, `0` NaN).

---

### BƯỚC 5: Đo tải tính toán và Mô phỏng hạ tầng CloudSim Plus
* **Các file code:**
  * Đo tải CPU & RAM thực nghiệm: [`work_load.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/work_load.py)
  * Đo lưu trữ & thông lượng Spark (CSV vs. Parquet): [`code/simulation/measure_storage.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/simulation/measure_storage.py)
  * Mô phỏng cụm VM trên CloudSim Plus 8.5.7: [`code/simulation/run_cloudsim_benchmark.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/simulation/run_cloudsim_benchmark.py)
  * Tổng hợp chi phí Compute, Storage & Network (GCP): [`code/simulation/analyze_cloud_costs.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/simulation/analyze_cloud_costs.py)
* **Nhiệm vụ & Phạm vi:**
  * Đo trực tiếp Process Tree CPU Time (Python Driver + JVM Spark Workers) và dung lượng I/O khi chạy Spark Gold Feature Engineering + Global ANN (`ANN_FULL_TRAIN`), xuất ra [`workload_profile.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/cloudsim_benchmark/workload_profile.csv) và [`storage_benchmark.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/cloudsim_benchmark/storage_benchmark.csv).
  * Mô phỏng hiệu năng, Makespan và chi phí 3 cấu hình cụm VM (`single`, `balanced`, `max_parallel`) trên 3 quy mô (`1x`, `10x`, `50x`) tại vùng `asia-southeast1`, xuất [`cloudsim_results.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/cloudsim_benchmark/cloudsim_results.csv), [`cost_comparison.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/cloudsim_benchmark/cost_comparison.csv) và [`storage_lifecycle.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/cloudsim_benchmark/storage_lifecycle.csv).
  * *Lưu ý phạm vi:* Bộ số liệu benchmark & CloudSim Plus 8.5.7 được thực hiện trên **9 tỉnh lõi** (trước khi bổ sung `Lâm Đồng` và `Tây Ninh` vào pipeline 11 tỉnh); xem chi tiết tại [`docs/cloudsim_benchmark.md`](file:///d:/năm%204/big%20data/Final_Project_Plan/docs/cloudsim_benchmark.md).

---

## 4. BẢNG TỔNG KẾT TOÀN BỘ CÁC FILE TRONG PIPELINE

| Bước | File thực thi | Input chính | Output chính | Công nghệ cốt lõi |
| :---: | :--- | :--- | :--- | :--- |
| **1** | `test2.py` | API CEM/TEDP | `lakehouse_storage/bronze/tedp_aqi_pm25_hourly.csv` | Python REST Ingestion & Monthly Checkpoint |
| **2** | `build_lakehouse_spark.py` | Bảng Bronze thô + Khí tượng | `silver/tedp_station`, `silver/tedp_province`, `gold/global_ann_features` | **100% Apache Spark 3.5.1 Pure Catalyst Window & Snappy Parquet** |
| **3** | `fetch_openmeteo_weather.py` | API Open-Meteo ERA5 | `data_test/weather_openmeteo_province_4y.csv` | REST API, CDS ERA5 BLH interpolation |
| **4a**| `train_global_ann.py` | `gold/global_ann_features/` (Parquet) | `best_ann_model.pt`, `metrics.json`, `predictions.csv`, `plots/learning_curve.png` | PyTorch Global ANN + Peak-Weighted Wrapped Huber + Direct Multi-Horizon |
| **4b**| `du_bao.py` | Checkpoint ANN + Silver Parquet | `data_test/du_bao/*.csv` (11 tỉnh × 168 giờ) | Direct Multi-Horizon 1..168h Serving (`--all-provinces`) |
| **5a**| `work_load.py` & `measure_storage.py` | Silver/Gold Parquet (9 tỉnh lõi) + ANN | `workload_profile.csv`, `storage_benchmark.csv` | Process Tree CPU Profiling & Spark Storage Benchmark |
| **5b**| `run_cloudsim_benchmark.py` & `analyze_cloud_costs.py` | `workload_profile.csv` + `storage_benchmark.csv` | `cloudsim_results.csv`, `cost_comparison.csv`, `storage_lifecycle.csv` | CloudSim Plus 8.5.7 (Java) & GCP Cost Analysis |
| **6** | `benchmark_spark_vs_pandas.py` | CSV vs. Parquet ở 1x, 10x, 50x | `output/cloudsim_benchmark/spark_storage_benchmark.csv` | Multi-Scale Storage & I/O Benchmark (Spark vs. Pandas) |

---

## 5. HƯỚNG DẪN CHẠY PIPELINE END-TO-END TRONG DOCKER

Toàn bộ hệ thống được đóng gói và vận hành chuẩn hóa bên trong Docker container `airquality-spark:3.5.1` (`8GB RAM`, `4 CPUs`):

```powershell
# 1. Chạy Master Orchestrator xây dựng toàn bộ Medallion Lakehouse (Spark Steps 1, 2, 3)
docker run --rm -m 8g --cpus 4 `
  -v "${PWD}:/workspace" -w /workspace `
  airquality-spark:3.5.1 `
  python3 code/lakehouse/build_lakehouse_spark.py --no-verify-diff

# 2. Huấn luyện mô hình Global ANN chốt từ tầng Gold Parquet (mặc định dùng cấu hình tối ưu, thêm --tune nếu muốn chạy Optuna)
docker run --rm -m 8g --cpus 4 `
  -v "${PWD}:/workspace" -w /workspace `
  airquality-spark:3.5.1 `
  python3 code/training/train_global_ann.py

# 3. Chạy suy luận dự báo Direct Multi-Horizon 1..168h cho toàn bộ 11 tỉnh thành
docker run --rm -m 8g --cpus 4 `
  -v "${PWD}:/workspace" -w /workspace `
  airquality-spark:3.5.1 `
  python3 code/training/du_bao.py --all-provinces

# 4. Đo tải thực nghiệm & chạy mô phỏng CloudSim Plus 8.5.7 + phân tích chi phí (9 tỉnh lõi)
docker run --rm -m 8g --cpus 4 `
  -v "${PWD}:/workspace" -w /workspace `
  airquality-spark:3.5.1 `
  bash -c "python3 work_load.py --epochs 250 && python3 code/simulation/measure_storage.py"
python code/simulation/run_cloudsim_benchmark.py
python code/simulation/analyze_cloud_costs.py
```
