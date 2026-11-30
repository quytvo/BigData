> **[Archival / Earlier-Iteration Note]** This document was authored during an earlier development iteration (some figures or early I_PM2.5 / 25,512h / 49-feature references may reflect pre-freeze milestones). For the verified **29/11/2026 final metrics (µg/m³, 240,768 Silver rows, Global ANN RMSE = 14.28 µg/m³, and CloudSim Plus 8.5.7 CLO5 results)**, refer to [README.md](../README.md), [docs/experimental_log.md](experimental_log.md), [docs/clo5_cloud_cost_tradeoff.md](clo5_cloud_cost_tradeoff.md), and [docs/ky_thuat_he_thong_giai_thich.md](ky_thuat_he_thong_giai_thich.md).

# KIẾN TRÚC VÀ QUY TRÌNH PIPELINE END-TO-END HỆ THỐNG DỰ BÁO BỤI MỊN PM2.5

Tài liệu này mô tả chi tiết kiến trúc kỹ thuật, luồng luân chuyển dữ liệu (Data Flow), thiết kế các tầng lưu trữ (Medallion Lakehouse Architecture), bộ **39 đặc trưng sạch** (lọc từ Gold Parquet và bổ sung 6 tích phân quỹ đạo khí tượng 24h) và quy trình vận hành End-to-End từ khâu thu thập dữ liệu (Ingestion) đến huấn luyện mô hình **Global ANN (Residual MLP + Peak-Weighted Wrapped Huber + Telescoping Direct Multi-Horizon `1..168h`)**, suy luận dự báo đa tầm nhìn 11 tỉnh và đo tải hạ tầng phục vụ mô phỏng CloudSim.

---

## 1. TỔNG QUAN KIẾN TRÚC HỆ THỐNG (SYSTEM ARCHITECTURE)

Hệ thống được thiết kế theo mô hình **Lakehouse Medallion Architecture 3 tầng (Bronze -> Silver -> Gold -> Serving)** kết hợp dữ liệu ô nhiễm không khí từ Cục Kiểm soát ô nhiễm môi trường (CEM/TEDP) và dữ liệu khí tượng tái phân tích/dự báo từ Open-Meteo (ERA5).

Toàn bộ quy trình ETL và trích xuất đặc trưng được xây dựng bằng **100% Apache Spark 3.5.1 Pure Catalyst Window Functions** (không dùng UDF, không dùng Pandas trong core processing), lưu trữ dưới định dạng Parquet nén Snappy phân vùng theo tỉnh (`province_name`).

```mermaid
flowchart TD
    subgraph Data_Sources ["1. Nguon Du Lieu Ngoai Vi"]
        S_TEDP["CEM / TEDP API - Quan trac o nhiem theo gio (28 tram)"]
        S_OM_ARCH["Open-Meteo Archive API - Khi tuong ERA5 lich su (01/2024 - 06/2026)"]
    end

    subgraph Bronze_Layer ["2. Bronze Layer (Raw Storage)"]
        B_PART["tedp_raw_monthly/*.csv - Checkpoint phan vung theo thang"]
        B_ALL["tedp_aqi_pm25_hourly.csv - Kho du lieu tho tong hop"]
    end

    subgraph Silver_Layer ["3. Silver Layer (Cleaned & Curated Parquet)"]
        C_STATION["silver/tedp_station/ - Lam sach cap tram (QCVN 05:2023)"]
        C_PROV["silver/tedp_province/ - Dong bo luoi gio 11 tinh (240.768 dong = 11 x 21.888 gio, 01/2024-06/2026)"]
        C_WEA["silver/weather_province/ - 8 bien khi tuong ERA5 dong bo theo gio va tinh"]
        MEMBERS["province_station_members_4y.csv - Metadata 17 tram thanh vien hop le"]
    end

    subgraph Gold_Layer ["4. Gold Layer (Atmospheric Feature Store Parquet — 70 cot Catalyst)"]
        G_FEAT["gold/global_ann_features/ - 240.240 dong x 70 cot (Snappy INT64 TIMESTAMP_MICROS, 1 file/tinh + In-Flight DQ Observation)"]
    end

    subgraph Serving_Layer ["5. Serving & Inference Layer (Direct Multi-Horizon 1..168h)"]
        M_WEIGHTS["output/global_ann_4y/best_ann_model.pt - Trong so Global ANN (Residual MLP + 7 Horizon Heads)"]
        PRED_OUT["data_test/du_bao/*.csv - Du bao truc tiep 1..168h cho 11 tinh (du_bao.py --all-provinces)"]
    end

    subgraph Simulation_Layer ["6. Infrastructure Benchmarking & CloudSim Plus 8.5.7 (9 tinh loi)"]
        SIM_PROF["work_load.py & measure_storage.py - Do tai CPU PySpark & Storage 1x/10x/50x"]
        SIM_OUT["workload_profile.csv & storage_benchmark.csv - 9 Map Tasks + ANN_FULL_TRAIN"]
        SIM_COST["run_cloudsim_benchmark.py & analyze_cloud_costs.py -> cloudsim_results.csv & cost_comparison.csv"]
        BENCH_IO["code/lakehouse/benchmark_spark_vs_pandas.py -> spark_storage_benchmark.csv"]
    end

    S_TEDP -->|"test2.py"| B_PART
    B_PART --> B_ALL
    B_ALL -->|"spark_preprocess_tedp.py"| C_STATION
    C_STATION -->|"spark_sync_province.py"| C_PROV
    C_STATION -->|"spark_sync_province.py"| MEMBERS
    S_OM_ARCH -->|"fetch_openmeteo_weather.py"| C_WEA
    C_PROV & C_WEA -->|"spark_feature_engineering.py"| G_FEAT
    G_FEAT -->|"train_global_ann.py"| M_WEIGHTS
    M_WEIGHTS & C_PROV & C_WEA -->|"du_bao.py (7 ngay cuoi 06/2026)"| PRED_OUT
    C_STATION & C_PROV & G_FEAT & M_WEIGHTS -->|"Process Tree CPU & Spark I/O"| SIM_PROF --> SIM_OUT --> SIM_COST
    G_FEAT -->|"benchmark_spark_vs_pandas.py"| BENCH_IO
```

---

## 2. THỐNG NHẤT VỀ SCHEMA VÀ ĐẶC TRẢ DỮ LIỆU CÁC TẦNG

### 2.1. Nhóm chỉ số chất lượng không khí (CEM/TEDP)
Đã chuẩn hóa và loại bỏ các trường thừa, tập trung vào 3 chỉ số cốt lõi tuân thủ QCVN 05:2023/BTNM và QĐ 1459/QĐ-TCMT:
* `pm25`: Chỉ số phụ bụi mịn PM2.5 (`PM205` trong TEDP - thang điểm AQI thành phần 0–500, không thứ nguyên). Đây là nhãn dự báo mục tiêu (`y`).
* `pm10`: Chỉ số phụ bụi PM10 (`PM10` trong TEDP - thang điểm 0–600).
* `aqi`: Chỉ số chất lượng không khí tổng hợp của trạm/tỉnh.

### 2.2. Nhóm 8 biến khí tượng bề mặt và đối lưu (Open-Meteo ERA5)
* `temperature_2m`: Nhiệt độ không khí tại độ cao 2m (°C).
* `relative_humidity_2m`: Độ ẩm tương đối tại 2m (%).
* `dew_point_2m`: Điểm sương nhiệt động (°C).
* `surface_pressure`: Áp suất khí quyển bề mặt (hPa).
* `precipitation`: Lượng mưa tích lũy theo giờ (mm).
* `wind_speed_10m`: Tốc độ gió tại 10m (chuẩn hóa đơn vị m/s).
* `wind_direction_10m`: Hướng gió theo độ tròn (0–360°).
* `boundary_layer_height`: Chiều cao lớp biên khí quyển (m) - quyết định thể tích đối lưu pha loãng chất ô nhiễm.

### 2.3. Cấu trúc 49 đặc trưng tầng Gold (`gold/global_ann_features/`)
Toàn bộ 49 features được tính toán tự động bằng **PySpark Catalyst Window Functions** theo phân vùng `province_name` và sắp xếp theo `datetime`:

1. **Chuỗi trễ quá khứ (Autoregressive Lags - 7 features):**
   * `pm25_lag_1h`, `pm25_lag_2h`, `pm25_lag_3h`, `pm25_lag_6h`, `pm25_lag_12h`, `pm25_lag_24h`, `pm25_lag_48h`.
2. **Thống kê cửa sổ trượt (Rolling Statistics - 6 features):**
   * `pm25_roll_mean_6h`, `pm25_roll_std_6h`.
   * `pm25_roll_mean_12h`, `pm25_roll_std_12h`.
   * `pm25_roll_mean_24h`, `pm25_roll_std_24h`.
3. **Biến nhiệt động lực học và đối lưu khí quyển (Atmospheric Physics - 5 features):**
   * `ventilation_coef`: Hệ số thông gió khí quyển = `wind_speed_10m * boundary_layer_height` (m²/s).
   * `dew_point_deficit`: Độ hụt điểm sương = `temperature_2m - dew_point_2m` (°C) - phản ánh độ bão hòa hơi nước và khả năng ngưng kết aerosol.
   * `temp_diff_24h`: Biến thiên nhiệt độ 24 giờ = `temperature_2m(t) - temperature_2m(t-24h)`.
   * `pressure_diff_24h`: Biến thiên áp suất bề mặt 24 giờ = `surface_pressure(t) - surface_pressure(t-24h)`.
   * `rh_diff_24h`: Biến thiên độ ẩm 24 giờ = `relative_humidity_2m(t) - relative_humidity_2m(t-24h)`.
4. **Chu kỳ thời gian tuần hoàn (Temporal Harmonic Cycles - 4 features):**
   * `hour_sin`, `hour_cos`: Mã hóa chu kỳ ngày đêm (24 giờ) qua hàm lượng giác.
   * `day_of_year_sin`, `day_of_year_cos`: Mã hóa chu kỳ mùa trong năm (365 ngày).
5. **Đặc trưng không gian địa lý (Spatial Coordinates - 2 features):**
   * `latitude_norm`, `longitude_norm`: Tọa độ trọng tâm 11 tỉnh chuẩn hóa theo Min-Max scaling.
6. **Biến khí tượng tức thời và độ trễ khí tượng (25 features):**
   * 8 biến khí tượng tại mốc `t` (nhiệt độ, độ ẩm, điểm sương, áp suất, mưa, tốc độ gió, hướng gió, BLH).
   * Các độ trễ khí tượng chính (`temp_lag_1h`, `temp_lag_24h`, `wind_lag_1h`, `wind_lag_24h`, `blh_lag_1h`, `blh_lag_24h`...).
7. **Nhãn mục tiêu (Target Label - 1 column):**
   * `pm25_lead_24h`: Giá trị PM2.5 tại mốc `t + 24 giờ` được tạo bằng hàm `lead("pm25", 24).over(window_spec)`.

---

## 3. CÁC BƯỚC THỰC THI PIPELINE END-TO-END

Quy trình vận hành từ khâu thu thập dữ liệu thô đến khi xuất bản kết quả dự báo và đo tải hạ tầng gồm 6 bước tuần tự:

### BƯỚC 1: Thu thập dữ liệu chất lượng không khí thô từ CEM API
* **Mã nguồn thực thi:** [`code/crawl_data/test2.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/crawl_data/test2.py)
* **Cơ chế hoạt động:**
  * Gọi API endpoint Cục Kiểm soát ô nhiễm môi trường: `https://tedp.vn/api/aqi_hour/search/findByStationIdInAndGetTimeBetweenOrderByGetTimeDesc`.
  * Checkpoint theo từng tháng (`lakehouse_storage/bronze/tedp_raw_monthly/*.csv`): Tự động phát hiện các tháng đã tải đủ trong quá khứ và bỏ qua; chỉ crawl bù phần dữ liệu mới của tháng hiện tại tới 23:59:59 của ngày hôm trước.
  * Xuất dữ liệu thô tổng hợp vào Bronze Layer: [`lakehouse_storage/bronze/tedp_aqi_pm25_hourly.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/lakehouse_storage/bronze/tedp_aqi_pm25_hourly.csv) (474.286 dòng).
* **Lệnh chạy:**
  ```powershell
  python code/crawl_data/test2.py
  ```

---

### BƯỚC 2: Xử lý dữ liệu lớn bằng PySpark Medallion Lakehouse
Toàn bộ ETL tầng Silver và Gold được điều phối thống nhất bởi master script:
* **Mã nguồn điều phối:** [`code/lakehouse/build_lakehouse_spark.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/lakehouse/build_lakehouse_spark.py)

Gồm 3 sub-pipeline Spark chạy tuần tự với 0% Pandas dependency:

#### 2.1. Bronze -> Silver Station ([`spark_preprocess_tedp.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/lakehouse/spark_preprocess_tedp.py))
* Đọc bảng thô Bronze CSV 474.286 dòng.
* Ép kiểu chuẩn (`province_id`, `station_id` định dạng chuỗi).
* Lọc ngưỡng vật lý QCVN 05:2023: PM2.5 trong [0, 500], PM10 trong [0, 600], AQI trong [0, 500].
* Nội suy tuyến tính chuỗi thời gian bằng Spark Catalyst Window `limit=3` cho các khoảng khuyết ngắn; các khoảng khuyết lớn hơn được gán cờ `median_filled`.
* Ghi dữ liệu Parquet nén Snappy phân vùng theo `province_name` tại `lakehouse_storage/silver/tedp_station/` (440.012 dòng).

#### 2.2. Silver Station -> Silver Province & Weather ([`spark_sync_province.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/lakehouse/spark_sync_province.py))
* Lọc tiêu chí độ phủ: Chỉ giữ các tỉnh có tỷ lệ giờ đo thật PM2.5 >= 80% -> Chốt **17 trạm thành viên** thuộc **11 tỉnh/thành phố**.
* Tối ưu DAG PySpark (Gói A): bọc **`F.broadcast(members_meta)`** cho `time_grid.crossJoin(...)` (Broadcast Hash Join không shuffle), gom các biểu thức cửa sổ nội suy hai chiều vào `.select(...)` và bỏ `bucketBy`.
* Ghi dữ liệu qua **`repartition("province_name").sortWithinPartitions("province_name", "datetime")`** với chuẩn timestamp **`TIMESTAMP_MICROS` (`INT64`)** (đạt `has_min_max=True` bật Parquet Row-Group Min/Max Data Skipping và đúng `1` file Snappy/tỉnh chống Small Files), gắn **Spark 3.5 `Observation` API** (`df.observe(...)`) thu thập chỉ số chất lượng In-Flight không tốn `.count()` phụ.
* Đầu ra tại `lakehouse_storage/silver/tedp_province/` (`240.768` dòng = 11 × 21.888 giờ) và `lakehouse_storage/silver/weather_province/`.

#### 2.3. Silver Province -> Gold Feature Store ([`spark_feature_engineering.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/lakehouse/spark_feature_engineering.py))
* Thực hiện phép Inner Join giữa bảng TEDP và bảng Khí tượng theo `(province_name, datetime)`.
* Tính sẵn toàn bộ **49 đặc trưng gốc + 9 đặc trưng mở rộng** (`blh_mean_24h`, `blh_min_24h`, `wind_mean_24h`, `vent_mean_24h`, `rh_mean_24h`, `rain_hours_24h`, `pm25_lag48`, `day_of_year_sin`, `day_of_year_cos`) cùng nhãn mục tiêu `y` bằng **100% Pure Catalyst Window (`w_order`, `w_fwd24`, 0 UDF)** — loại bỏ hoàn toàn bước tính bù Pandas trong `train_global_ann.py`.
* Giữ nguyên lọc biên 24 giờ (`240.240` dòng × `70` cột, cho phép đúng `264` giá trị `NULL` ở 24h đầu mỗi tỉnh cho `pm25_lag48`), ghi qua `repartition("province_name").sortWithinPartitions("province_name", "target_time").observe(...)` chuẩn `INT64/TIMESTAMP_MICROS`.
* [`build_lakehouse_spark.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/lakehouse/build_lakehouse_spark.py) tổng hợp báo cáo In-Flight Data Quality ra [`output/lakehouse_dq_report.txt`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/lakehouse_dq_report.txt) & `.json` và kiểm định **Data Diff 59/59 cột** (`max_abs_diff = 2.21e-6 < 1e-5`) tại [`output/lakehouse_verification_report.txt`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/lakehouse_verification_report.txt).

* **Lệnh chạy master:**
  ```powershell
  python code/lakehouse/build_lakehouse_spark.py --no-verify-diff
  ```

---

### BƯỚC 3: Đồng bộ dữ liệu khí tượng lịch sử Open-Meteo ERA5
* **Mã nguồn thực thi:** [`code/crawl_data/fetch_openmeteo_weather.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/crawl_data/fetch_openmeteo_weather.py)
* **Cơ chế hoạt động:**
  * Đọc dải thời gian `[t_min, t_max]` (`2024-01-01 00:00:00` → `2026-06-30 23:00:00`) từ dữ liệu tỉnh.
  * Gửi request theo khối thời gian (`CHUNK_DAYS = 366`) tới Open-Meteo Historical Weather API theo tọa độ trọng tâm của từng tỉnh.
  * Tự động bù các giờ cuối của ERA5 bằng Historical Forecast API (nếu có gap ngắn) và điền `boundary_layer_height` từ `fill_era5_blh_cds.py`.
  * Đồng bộ 1-1 về mặt timestamp và vị trí địa lý với file TEDP.
* **Đầu ra chính:**
  * [`data_test/weather_openmeteo_province_4y.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/data_test/weather_openmeteo_province_4y.csv) (240.768 dòng = 11 tỉnh x 21.888 giờ, đủ 8 biến khí tượng).
* **Lệnh chạy:**
  ```powershell
  python code/crawl_data/fetch_openmeteo_weather.py
  ```

---

### BƯỚC 4: Huấn luyện Global ANN (39 đặc trưng + Direct Multi-Horizon) và Dự báo 168 giờ
* **Mã nguồn thực thi:**
  * Huấn luyện: [`code/training/train_global_ann.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/training/train_global_ann.py)
  * Suy luận dự báo: [`code/training/du_bao.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/training/du_bao.py)

#### 4.1. Huấn luyện Global ANN (Residual MLP + Peak-Weighted Wrapped Huber + Direct Multi-Horizon)
* Đọc trực tiếp tầng Gold Parquet (`280.104` dòng → `279.576` mẫu sau `pm25_lag48`), lọc đa cộng tuyến còn **39 đặc trưng sạch** (kèm **6 tích phân quỹ đạo thời tiết 24h**: `blh_mean_24h`, `blh_min_24h`, `wind_mean_24h`, `vent_mean_24h`, `rh_mean_24h`, `rain_hours_24h`).
* Tự động khử nhiễm bẩn các đoạn nối thẳng dài (`> 6h`) bằng **Met-Diurnal Imputation** (fit duy nhất trên 70% Train) và loại `4,455` nhãn nội suy (`is_inserted == 1`) khỏi hàm loss.
* Chia **70% Train (`195.701`) / 10% Val (`27.951`) / 20% Test (`55.924`)** theo trục thời gian (`Zero Data Leakage`).
* Huấn luyện **Pha 2 (`+24h`)** bằng Residual MLP (`hidden_dim=64`, `n_layers=3`, `dropout=0.20`, `station_embedding=8`) với **Peak-Weighted Asymmetric Wrapped Huber Loss (`station_year`)** (`huber_delta=30.0`, `peak_threshold=50.0`, `peak_alpha=0.60`, `peak_beta=0.35`), đạt **`Val RMSE = 24.12`** (`R² = 0.672`), **`Test RMSE = 17.14`** (`+18.54%`, vượt Baseline **`11/11` tỉnh**).
* Huấn luyện **Pha 2B (`Telescoping Direct Multi-Horizon`)** cho Ngày 1..7 (`+24h .. +168h`), giảm sai số từ `+18.54%` (Ngày 1) đến **`+31.80%`** (Ngày 7: `20.65` vs Baseline `30.28`).
* Lưu checkpoint tại `output/global_ann_4y/best_ann_model.pt`, báo cáo `metrics.json`, `predictions.csv`, bảng đóng góp đặc trưng và `plots/learning_curve.png`.
* **Lệnh chạy:**
  ```powershell
  # Chạy huấn luyện chốt (mặc định dùng DEFAULT_BEST_CONFIG, thêm --tune nếu muốn chạy Optuna HPO)
  C:\Users\tuf\AppData\Local\Programs\Python\Python311\python.exe -X utf8 code/training/train_global_ann.py
  ```

#### 4.2. Chạy suy luận dự báo Direct Multi-Horizon 1 → 168 giờ (Inference Serving)
Tầng dự báo [`du_bao.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/training/du_bao.py) đọc trực tiếp từ tầng Silver Parquet (`silver/tedp_province` và `silver/weather_province`) và suy luận **trực tiếp 7 tầm nhìn (1 → 168 giờ, không cuốn chiếu đệ quy)**:
1. Chỉ sử dụng quan trắc ô nhiễm thật `<= forecast_origin` (xóa sạch nhãn thực đo sau mốc xuất phát).
2. Kết hợp trạng thái ô nhiễm gốc với khí tượng từng ngày đích (Ngày 1..7) qua 39 đặc trưng chuẩn hóa bằng đúng `StandardScaler` lưu trong checkpoint.
3. Xuất kết quả **168/168 mốc giờ (7 ngày × 24 giờ), `0` NaN** cho từng tỉnh hoặc đồng loạt cả 11 tỉnh.

* **Lệnh chạy suy luận dự báo:**
  ```powershell
  # Dự báo 168 giờ cho toàn bộ 11 tỉnh thành bằng 1 lệnh:
  C:\Users\tuf\AppData\Local\Programs\Python\Python311\python.exe -X utf8 code/training/du_bao.py --all-provinces

  # Hoặc dự báo riêng cho 1 tỉnh (ví dụ Hà Nội):
  C:\Users\tuf\AppData\Local\Programs\Python\Python311\python.exe -X utf8 code/training/du_bao.py --province "Hà Nội"
  ```
* **Đầu ra:** 11 tệp CSV chi tiết (`168` dòng/tỉnh) tại `data_test/du_bao/<ten_tinh>.csv` gồm: `forecast_datetime`, `horizon_hour`, `forecast_mode` (`Direct_MultiHorizon_1_to_168h`), `pm25_actual`, `pm25_pred_ann`, `pm25_baseline_24h`, `air_quality_level` và các chỉ số vi khí hậu.

---

### BƯỚC 5: Đo tải tính toán thực nghiệm và Mô phỏng hạ tầng CloudSim Plus 8.5.7
* **Mã nguồn thực thi:**
  * Đo tải CPU & RAM thực nghiệm: [`work_load.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/work_load.py)
  * Đo lưu trữ & thông lượng Spark (CSV vs. Parquet, 1x/10x/50x): [`code/simulation/measure_storage.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/simulation/measure_storage.py)
  * Mô phỏng cụm VM trên CloudSim Plus 8.5.7: [`code/simulation/run_cloudsim_benchmark.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/simulation/run_cloudsim_benchmark.py) (gọi container Maven/JDK trong [`code/simulation/run_cloudsim_plus.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/simulation/run_cloudsim_plus.py))
  * Tổng hợp chi phí Compute, Storage & Network (GCP): [`code/simulation/analyze_cloud_costs.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/simulation/analyze_cloud_costs.py)
  * Benchmark phụ trợ Spark vs. Pandas: [`code/lakehouse/benchmark_spark_vs_pandas.py`](file:///d:/năm%204/big%20data/Final_Project_Plan/code/lakehouse/benchmark_spark_vs_pandas.py)

> [!NOTE]
> **Phạm vi dữ liệu CloudSim Plus (9 tỉnh lõi):** Bộ benchmark & mô phỏng CloudSim trong `code/simulation/` được thực hiện trên **9 phân vùng tỉnh lõi** (`Bắc Ninh`, `Gia Lai`, `HCM`, `Hà Nội`, `Hưng Yên`, `Hải Phòng`, `Ninh Bình`, `Quảng Ngãi`, `Đà Nẵng`) trước khi bổ sung thêm `Lâm Đồng` và `Tây Ninh` vào pipeline Lakehouse/ANN 11 tỉnh. Chi tiết giả định mô phỏng xem tại [`docs/cloudsim_benchmark.md`](file:///d:/năm%204/big%20data/Final_Project_Plan/docs/cloudsim_benchmark.md).

#### 6.1. Đo tải CPU Process Tree PySpark (`work_load.py`)
* Sử dụng `psutil` theo dõi toàn bộ cây tiến trình (Python Driver + JVM Spark Executor workers) sau 4 lượt Spark warmup để loại bỏ độ trễ khởi tạo JVM/Catalyst.
* Đo tải thực tế 9 Map Tasks (`MAP_01`..`MAP_09`, giai đoạn `MAP_DATA_PREP`) tương ứng 9 phân vùng tỉnh khi chạy `spark_feature_engineering` + ghi Parquet, và 1 Reduce Task huấn luyện Global ANN (`ANN_FULL_TRAIN`, giai đoạn `REDUCE_ANN_FULL_TRAIN`).
* Xuất hồ sơ đo thực nghiệm (`measurement_source = measured`) tại [`output/cloudsim_benchmark/workload_profile.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/cloudsim_benchmark/workload_profile.csv).

#### 6.2. Đo lưu trữ đa quy mô & Mô phỏng CloudSim Plus 8.5.7
* `measure_storage.py`: đo kích thước lưu trữ và thời gian quét CSV vs. Parquet (Partition Pruning theo tỉnh) bằng chính PySpark trên 3 quy mô `1x`, `10x`, `50x`, xuất [`output/cloudsim_benchmark/storage_benchmark.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/cloudsim_benchmark/storage_benchmark.csv).
* `run_cloudsim_benchmark.py`: quy đổi `total_cpu_time_sec` thành Cloudlets (1.000 MIPS/vCPU) và chạy trên CloudSim Plus 8.5.7 cho 3 cấu hình cụm (`single`: 1 VM `e2-standard-2`, `balanced`: 3 VM `e2-standard-4`, `max_parallel`: 9 VM `c2-standard-8`), xuất [`output/cloudsim_benchmark/cloudsim_results.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/cloudsim_benchmark/cloudsim_results.csv).
* `analyze_cloud_costs.py`: kết hợp kết quả trên để tính bảng chi phí compute/Run, chi phí biên mỗi phút tiết kiệm, cận trên cross-zone network và vòng đời lưu trữ 14 tháng (Hot Standard / Warm Nearline / Cold Archive) tại [`output/cloudsim_benchmark/cost_comparison.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/cloudsim_benchmark/cost_comparison.csv) và [`output/cloudsim_benchmark/storage_lifecycle.csv`](file:///d:/năm%204/big%20data/Final_Project_Plan/output/cloudsim_benchmark/storage_lifecycle.csv).

---

## 4. HƯỚNG DẪN THỰC THI PIPELINE TRONG DOCKER CONTAINER

Để đảm bảo tính độc lập môi trường và khả năng tái lập 100% (Reproducibility), toàn bộ pipeline được cấu hình chạy trong Docker container `airquality-spark:3.5.1` (`8GB RAM`, `4 CPUs`):

```powershell
# 1. Chạy Master Orchestrator xây dựng toàn bộ Medallion Lakehouse (Spark Steps 1, 2, 3)
docker run --rm -m 8g --cpus 4 `
  -v "${PWD}:/workspace" -w /workspace `
  airquality-spark:3.5.1 `
  python3 code/lakehouse/build_lakehouse_spark.py --no-verify-diff

# 2. Huấn luyện Global ANN chốt từ tầng Gold Parquet (mặc định không bật Optuna; thêm --tune nếu cần)
docker run --rm -m 8g --cpus 4 `
  -v "${PWD}:/workspace" -w /workspace `
  airquality-spark:3.5.1 `
  python3 code/training/train_global_ann.py

# 3. Chạy suy luận dự báo Direct Multi-Horizon 1..168h cho toàn bộ 11 tỉnh
docker run --rm -m 8g --cpus 4 `
  -v "${PWD}:/workspace" -w /workspace `
  airquality-spark:3.5.1 `
  python3 code/training/du_bao.py --all-provinces

# 4. Đo tải CPU PySpark & Storage benchmark (9 tỉnh lõi) trong Docker
docker run --rm -m 8g --cpus 4 `
  -v "${PWD}:/workspace" -w /workspace `
  airquality-spark:3.5.1 `
  bash -c "python3 work_load.py --epochs 250 && python3 code/simulation/measure_storage.py"

# 5. Chạy mô phỏng CloudSim Plus 8.5.7 (Maven/JDK container) & phân tích chi phí GCP
python code/simulation/run_cloudsim_benchmark.py
python code/simulation/analyze_cloud_costs.py
```

---

## 5. BẢNG QUY ƯỚC DATA CONTRACT VÀ INTERFACE GIỮA CÁC THÀNH VIÊN

Nhằm đảm bảo 4 thành viên phối hợp trơn tru và không xảy ra xung đột interface, quy ước chuẩn đầu ra giữa các tầng như sau:

| Tầng / Giai đoạn | File / Thư mục đầu ra | Định dạng | Schema & Khóa chính | Phân vùng (Partition) | Người phụ trách chính |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Bronze Ingestion** | `lakehouse_storage/bronze/tedp_aqi_pm25_hourly.csv` | CSV | `station_id`, `station_code`, `datetime`, `pm25`, `pm10`, `aqi` | Phân chia file theo tháng | Member 1 (Infra / Data Eng) |
| **Silver Station** | `lakehouse_storage/silver/tedp_station/` | Parquet | `station_id`, `province_name`, `datetime`, `pm25`, `pm10`, `aqi`, `*_imputed` | `province_name` | Member 1 (Infra / Data Eng) |
| **Silver Province** | `lakehouse_storage/silver/tedp_province/` | Parquet | `province_name`, `datetime`, `pm25`, `pm10`, `aqi`, `latitude`, `longitude` | `province_name` | Member 2 (Processing / ETL) |
| **Silver Weather** | `lakehouse_storage/silver/weather_province/` | Parquet | `province_name`, `datetime`, 8 biến khí tượng ERA5 | `province_name` | Member 2 (Processing / ETL) |
| **Gold Feature Store**| `lakehouse_storage/gold/global_ann_features/` | Parquet (`INT64/TIMESTAMP_MICROS`) | `province_name`, `target_time`, 70 cột (49 gốc + 9 Catalyst mới + `y` + metadata) | `province_name` (1 file/tỉnh đã sắp xếp) | Member 2 & Member 3 |
| **In-Flight DQ Audit** | `output/lakehouse_dq_report.txt` & `.json` | TXT / JSON | Báo cáo kiểm toán chất lượng dữ liệu thu qua Spark 3.5 `Observation` API (0 lượt `.count()` phụ) | None | Member 2 (Processing / ETL) |
| **Deep Learning** | `output/global_ann_4y/best_ann_model.pt` | PyTorch | Trọng số Global ANN (Residual MLP + 7 Direct Multi-Horizon Heads + Scaler) | None | Member 3 (ML / Advanced Analytics) |
| **Multi-Horizon Serving**| `data_test/du_bao/<province>.csv` | CSV | `forecast_datetime`, `horizon_hour`, `forecast_mode`, `pm25_pred_ann`, `pm25_baseline_24h`, `air_quality_level` | None | Member 4 (Serving / Integration) |
| **Cloud Profiling** | `output/cloudsim_benchmark/workload_profile.csv` | CSV | `task_id`, `task_stage`, `province_name`, `wall_time_sec`, `total_cpu_time_sec`, `selected_provinces` | None (9 tỉnh lõi) | Member 1 (Infra Lead) |
| **CloudSim & Cost** | `output/cloudsim_benchmark/cost_comparison.csv` | CSV | `scale`, `config`, `makespan_sec`, `compute_usd_per_run`, `steady_storage_usd_per_month` | None (9 tỉnh lõi) | Member 1 (Infra Lead) |
