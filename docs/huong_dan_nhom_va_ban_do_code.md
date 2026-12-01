# HƯỚNG DẪN NHẬP MÔN REPOSITORY, BẢN ĐỒ CODE & ÔN TẬP BẢO VỆ CHO NHÓM

> **Dành cho 4 thành viên nhóm MSIS406.R12.CTTT:** Quý (`23521322`), Bảo (`23520094`), Hiếu (`23520497`), Dương (`23520347`).  
> **Mục tiêu:** Giúp bất kỳ thành viên nào (kể cả chưa từng mở repo) chỉ cần **20–30 phút đọc tài liệu này** là hiểu trọn luồng hệ thống **Delta Lakehouse 3.2.0 + CloudSim Plus 8.5.7**, biết mở đúng tệp code khi giảng viên hỏi đột xuất trong Q&A, và thống nhất tuyệt đối 100% số liệu chốt (`01/12/2026`).

---

## 1. LỘ TRÌNH ĐỌC NHANH 30 PHÚT CHO NGƯỜI MỚI VÀO REPO

Nếu bạn mới kéo repo về lần đầu, **đọc đúng theo 4 bước sau** (không cần đọc lan man từng dòng code):

1. **Phút 0–5 — Đọc [README.md](../README.md):** Nắm bức tranh tổng thể, bảng số liệu cốt lõi và 6 bước chạy lại hệ thống bằng Docker.
2. **Phút 5–15 — Đọc [ky_thuat_he_thong_giai_thich.md](ky_thuat_he_thong_giai_thich.md):** Nắm 30 kỹ thuật chính bằng ngôn ngữ học thuật dễ hiểu (không có code), biết rõ *dự án dùng kỹ thuật gì để giải quyết vấn đề gì*.
3. **Phút 15–22 — Xem Mục 2 & Mục 4 bên dưới:** Biết chính xác từng tệp code nằm ở đâu và học thuộc **15 con số bất di bất dịch**.
4. **Phút 22–30 — Đọc phần vai trò của riêng bạn ở Mục 3 + Kịch bản thuyết trình:** Đọc kỹ slide bạn phụ trách và 10 câu Q&A trong `báo cáo/Presentation_Script_15min_MSIS406_EN_Visual.pdf` *(nhớ xin link Drive/Zalo vì thư mục `/báo cáo` được đặt trong `.gitignore`)*.

---

## 2. BẢN ĐỒ TOÀN BỘ LUỒNG DỮ LIỆU & TỪNG TỆP CODE

### 2.1. Sơ đồ luồng chạy End-to-End (Input → Code → Output)

```text
[1. THU NẠP BRONZE]
  CEM/TEDP API ──► code/crawl_data/test2.py ──────────────────────────► lakehouse_storage/bronze/tedp_raw_monthly/ (391,805 dòng)
  Open-Meteo   ──► code/crawl_data/fetch_openmeteo_weather.py ────────► data_test/weather_openmeteo_province_4y.csv (80% thời tiết)
  CDS ERA5 .nc ──► code/crawl_data/fetch_era5_cds_weather.py (h5py) ──► lakehouse_storage/bronze/era5_cds_blh/ (1,29 GB, 20% BLH 2024)
                                                                                 │
[2. XỬ LÝ PHÂN TÁN PYSPARK + DELTA LAKE 3.2.0 (100% NATIVE SPARK SQL, 0 PYTHON UDF)] ▼
  code/lakehouse/spark_session.py          (Khởi tạo SparkSession: local[4], 5GB driver, Delta 3.2.0, AQE, Arrow, Kryo, UTC)
  code/lakehouse/delta_io.py               (Bộ đọc snapshot Delta chuẩn xác qua Rust deltalake + Spark reader, tránh file stale)
  code/lakehouse/spark_preprocess_tedp.py  (Bronze → Silver Delta cấp trạm: 373,554 dòng × 32 cột + _delta_log/)
  code/lakehouse/spark_sync_province.py    (Silver trạm → Silver Delta 11 tỉnh: 240,768 dòng × 34 cột + thời tiết 19 cột)
  code/lakehouse/spark_feature_engineering.py (Silver → Gold Delta: 240,240 dòng × 70 cột, 58 đặc trưng + Delta ACID replaceWhere)
  code/lakehouse/build_lakehouse_spark.py  (Bộ điều phối chung + Observation API + Fail-Fast DQ + Data Diff Pandas)
       ├──► lakehouse_storage/silver/{tedp_station, tedp_province, weather_province}/ (_delta_log/ ACID)
       ├──► lakehouse_storage/gold/global_ann_features/ (_delta_log/ ACID) + feature_registry.json (gold_v3.0_delta)
       └──► output/lakehouse_dq_report.txt  &  output/lakehouse_verification_report.txt

[3. NHÁNH XỬ LÝ LUỒNG HỢP NHẤT (UNIFIED STREAMING + DELTA MERGE)]
  code/lakehouse/spark_streaming_ingest.py (Watermark 6h, cửa sổ 1h, availableNow=True, foreachBatch + DeltaTable.merge())
       └──► output/cloudsim_benchmark/streaming_benchmark.csv (104.62 dòng/giây, 0 trùng lặp, --mode merge-silver)

[4. MÔ HÌNH DỰ BÁO ĐA TẦM NHÌN (1..168h, seed = 42)]
  code/training/common.py                  (Nạp Silver Delta qua delta_io snapshot reader + fallback CSV)
  code/training/train_global_ann.py        (Projection Pushdown 50/70 cột trên Gold Delta → 39 đặc trưng, Residual MLP 128×2 GELU)
  code/training/benchmark_baselines.py     (Đối sánh 6 mô hình: Global ANN, RF, LightGBM, Vanilla MLP, Ridge, Persistence)
       └──► output/global_ann_4y/{best_ann_model.pt, metrics.json, baseline_comparison.csv}

[5. ĐO TẢI DOCKER, BENCHMARK 1x/10x/50x & MÔ PHỎNG CLOUDSIM PLUS 8.5.7 (CLO5)]
  Dockerfile.spark                         (Đóng gói airquality-spark:3.5.1 + Delta 3.2.0 + deltalake, --cpus 4 -m 8g)
  work_load.py                             (Đo wall-time/CPU/RAM thật cho 11 MAP Delta + 1 REDUCE Global ANN trong Docker)
  code/simulation/measure_storage.py       (Đo Spark CSV vs. Spark Delta Lake tại 1x / 10x / 50x = 12,04M dòng)
  code/simulation/run_cloudsim_benchmark.py + CloudSimBenchmark.java (Chạy CloudSim Plus 8.5.7 cho 12 kịch bản Delta Lake)
  code/simulation/analyze_cloud_costs.py   (Tính chi phí GCP asia-southeast1, _delta_log ops, vòng đời 14 tháng & GPU T4)
       └──► output/cloudsim_benchmark/{workload_profile.csv, storage_benchmark.csv, cost_comparison.csv, sensitivity_analysis.csv}

[6. KIỂM THỬ TỰ ĐỘNG (QA)]
  tests/test_*.py (8 bộ kiểm thử cốt lõi, 47 test cases) ──► output/pytest_execution_log.txt (47/47 PASS trong Docker, 105,81 s)
```

### 2.2. Bảng tra cứu nhanh trong phòng Q&A ("Cô hỏi kỹ thuật X → mở đúng file & dòng nào")

| Nếu cô hỏi về kỹ thuật / bằng chứng... | Mở ngay tệp này | Vị trí chính xác trong code / log |
| :--- | :--- | :--- |
| **Per-Station Watermark & Ghi nguyên tử (Bronze)** | `code/crawl_data/test2.py` | `load_watermark` / `save_watermark` (`tmp_path.replace`, dòng `817–864`) |
| **Đọc lưới ERA5 NetCDF4 1,29 GB ít RAM (`h5py`)** | `code/crawl_data/fetch_era5_cds_weather.py` | `h5py.File(..., "r")` chunk-aligned slicing (dòng `323–350`, `883`) |
| **Cấu hình SparkSession + Delta Lake 3.2.0** | `code/lakehouse/spark_session.py`<br>`code/lakehouse/delta_io.py` | `DeltaSparkSessionExtension` + `DeltaCatalog`<br>Snapshot reader `read_lakehouse_pandas()` |
| **Broadcast Hash Join (0 Shuffle)** | `code/lakehouse/spark_preprocess_tedp.py`<br>`code/lakehouse/spark_sync_province.py` | `F.broadcast(station_medians_df)`<br>`F.broadcast(members_meta)` |
| **Fail-Fast DQ Gates & Observation API** | `code/lakehouse/build_lakehouse_spark.py`<br>`output/lakehouse_dq_report.txt` | `assert_dq_gates()`<br>Báo cáo 0 null, 0 nồng độ âm |
| **58 đặc trưng Catalyst & Delta ACID `replaceWhere`** | `code/lakehouse/spark_feature_engineering.py` | `build_gold_features_dataframe()`<br>`rebuild_gold_incremental_province()` (Delta `replaceWhere` + Time Travel) |
| **Data Diff Spark Delta vs. Pandas (`max = 2,29e-7`)** | `output/lakehouse_verification_report.txt` | Toàn bộ bảng 59/59 cột PASS (`< 1e-5`) |
| **Unified Streaming (`Watermark 6h` + `DeltaTable.merge()`)** | `code/lakehouse/spark_streaming_ingest.py` | `.withWatermark("event_time", ...)`<br>`run_streaming_merge_to_silver()` (`--mode merge-silver`) |
| **Projection Pushdown (50/70 cột), Residual MLP & Wrapped Huber Loss** | `code/training/train_global_ann.py` | `load_features_dataset()`, `ResidualMLPBlock`, `WrappedLoss` |
| **So sánh 6 mô hình (`Global ANN #1/6`)** | `code/training/benchmark_baselines.py`<br>`output/global_ann_4y/baseline_comparison.csv` | Bảng kết quả 6 mô hình (`seed = 42`) |
| **CloudSim Plus 8.5.7 Elastic (hủy 2 worker sau MAP)** | `code/simulation/cloudsim_plus/src/main/java/vn/bigdata/CloudSimBenchmark.java` | `broker.setVmDestructionDelayFunction(...)` |
| **Biểu giá GCP `asia-southeast1` & Độ nhạy GPU T4** | `code/simulation/analyze_cloud_costs.py`<br>`output/cloudsim_benchmark/sensitivity_analysis.csv` | `GPU_T4_VM_USD_PER_HOUR = 0.6540`<br>`write_sensitivity_analysis()` |
| **Bằng chứng 47/47 test cases PASS trong Docker** | `output/pytest_execution_log.txt` | Dòng cuối: `47 passed, 1 warning in 105.81s` |

---

## 3. PHÂN VAI ÔN TẬP & CÂU HỎI Q&A TRỌNG TÂM THEO 4 THÀNH VIÊN

> **Lưu ý rubric của cô:** Phần **Hỏi đáp cá nhân (`E1 = 1,0` điểm)** chấm riêng **từng sinh viên** — tất cả 4 bạn bắt buộc phải tham gia trả lời bằng tiếng Anh (mỗi câu trả lời gọn `25–35 giây`: *Kết luận thẳng trước → dẫn 1–2 số đo → dừng gọn*).

### Thành viên 1 — Võ Hoàng Quý (`23521322`) · *Data & Storage Engineer*
- **Phạm vi nắm chắc:** Bronze (`asyncio` + `h5py` Peak RSS `249,62 MB`), Silver–Gold PySpark trên **Delta Lake 3.2.0** (0 Python UDF, `BroadcastHashJoin`, `Observation API`, `Fail-Fast`, `_delta_log/` ACID, Time Travel `versionAsOf`), cập nhật gia tăng **Delta `replaceWhere`** (`[S-24h, E+48h]`) và Unified Streaming (`Watermark 6h`, `availableNow=True`, `DeltaTable.merge()`).
- **Tài liệu cần đọc kỹ:** Mục 1–19 trong [ky_thuat_he_thong_giai_thich.md](ky_thuat_he_thong_giai_thich.md) + Chương 3 báo cáo.
- **3 câu cô rất dễ hỏi trực tiếp:**
  1. *Tại sao không dùng Python UDF trong Spark và chứng minh bằng cách nào?* → Python UDF tốn serialization qua socket JVM ↔ Python (chậm 10×–50×); chứng minh qua AST test trong `test_lakehouse_catalyst_dq.py` + Spark Web UI `BroadcastHashJoin (0 Shuffle)` + 59 cột Data Diff `< 1e-5` (max `2,29e-7`).
  2. *Hệ thống đảm bảo tính toàn vẹn ACID, cập nhật phân vùng và hợp nhất Batch + Streaming bằng cách nào?* → Toàn bộ Silver và Gold dùng **Delta Lake 3.2.0** với nhật ký giao dịch `_delta_log/`. Cập nhật gia tăng dùng `option("replaceWhere", ...)` để thay thế nguyên tử 1 tỉnh và giữ lịch sử **Time Travel (`versionAsOf=0`)**; nhánh Streaming dùng `foreachBatch` + `DeltaTable.merge()` để upsert trực tiếp vào Silver Delta (`0` trùng lặp).
  3. *Vì sao chọn File-Stream + `availableNow=True` thay vì chạy Kafka 24/7?* → Trạm quan trắc gửi theo giờ chứ không theo mili-giây; `availableNow=True` giữ trọn ngữ nghĩa `Watermark 6h` + `Checkpoint` + Delta `MERGE` (`0` trùng lặp sau crash) nhưng cắt giảm `~93%` chi phí đám mây (`~$1,77` vs `~$26,50/tháng`).

### Thành viên 2 — Đỗ Hoàng Bảo (`23520094`) · *ML & Analytics Engineer*
- **Phạm vi nắm chắc:** EDA 11 tỉnh (`µg/m³`, Bắc vs Nam, ngược pha BLH, mưa `-42,9%`, VIF loại `dew_point_deficit`, ACF `24h/48h`), Projection Pushdown (`50/70` cột qua `delta_io` Rust `deltalake` → `39` đặc trưng), 4 chốt chống rò rỉ dữ liệu, Global ANN (`128×2` GELU + `8d` Station Embedding + Peak-Weighted Asymmetric Huber + 7 đầu dự báo trực tiếp), và bảng 6 mô hình.
- **Tài liệu cần đọc kỹ:** Mục 20–25 trong [ky_thuat_he_thong_giai_thich.md](ky_thuat_he_thong_giai_thich.md) + Chương 3.2 & Chương 4–5.2 báo cáo.
- **3 câu cô rất dễ hỏi trực tiếp:**
  1. *LightGBM chạy `1,11 s` đạt RMSE `14,37`, Random Forest `14,29`, còn Global ANN tốn `232 s` chỉ đạt `14,28`. Tại sao vẫn chọn Global ANN?* → Thừa nhận thẳng: trên 1 `seed = 42`, RMSE trung bình gần như tương đương (`14,28` vs `14,29`), nhưng ưu thế quyết định của Global ANN là **Peak `>50 µg/m³` Recall đạt `62,66%`** (hơn LightGBM `54,47%` tới `+8,2` điểm phần trăm và hạ Peak RMSE xuống `28,59`) nhờ hàm mất mát nhấn đỉnh QCVN, đồng thời xuất 1 lần cả **7 ngày (`+24h..+168h`)** trong 1 mô hình.
  2. *Tập Test dùng ERA5 tái phân tích (`Perfect Prognosis`) và nội suy hai đầu (`bidirectional`) có làm kết quả quá lạc quan không?* → Minh bạch 2 điểm: (a) ERA5 tạo cận trên công bằng để so 6 thuật toán, vận hành thực tế bằng NWP (ECMWF/GFS) sẽ có sai số cao hơn ở Ngày 5–7; (b) nội suy chỉ chiếm `2,10%–2,15%` tập Test, `Target Mask Loss` loại bỏ `3.302` nhãn nội suy lúc học, chấm riêng mẫu đo thật `test_authentic` vẫn đạt `14,32 µg/m³` (`+18,61%`), và code đã sẵn cờ `imputation_mode="causal"`.
  3. *Tại sao Global ANN thua Persistence ở Quảng Ngãi (`-2,93%`)?* → Quảng Ngãi chỉ có 1 trạm đo nhưng ghi nhận đỉnh cục bộ cao nhất cả nước (`337,41 µg/m³`), không đồng pha với lưới thời tiết ERA5 thô → cần bổ sung ảnh vệ tinh MODIS/Sentinel-5P AOD.

### Thành viên 3 — Trương Minh Hiếu (`23520497`) · *Simulation & QA Engineer*
- **Phạm vi nắm chắc:** Container Docker `airquality-spark:3.5.1` (`--cpus 4 -m 8g`, pre-baked Delta Lake 3.2.0 + `deltalake`), hiệu chỉnh Cloudlet theo `wall_time_sec` 4 vCPU, benchmark Spark CSV vs. Delta Lake `1x / 10x / 50x` (`12,04M` dòng), kiến trúc Java CloudSim Plus 8.5.7 (`CloudSimBenchmark.java` + `setVmDestructionDelayFunction`), và bộ 8 bộ test cốt lõi `pytest` (`47/47` PASS trong `105,81 s`).
- **Tài liệu cần đọc kỹ:** Mục 26–28 trong [ky_thuat_he_thong_giai_thich.md](ky_thuat_he_thong_giai_thich.md) + [cloudsim_benchmark.md](cloudsim_benchmark.md) + Mục 5.1, 5.3, 5.4.1 báo cáo.
- **3 câu cô rất dễ hỏi trực tiếp:**
  1. *Dữ liệu thật `1x` chỉ có `240.768` dòng (~12,20 MB Delta Lake), tại sao bài toán này thuộc phạm vi Big Data?* → Trả lời bằng 3 bằng chứng định lượng (Mục 1.5): (a) ngay ở `1x`, lưới 3D ERA5 NetCDF4 đã nặng `1,29 GB`, phải đọc cắt lát `h5py` mới giữ Peak RSS `249,62 MB`; (b) khi nhân quy mô quốc gia `63` tỉnh / `550` trạm (`10x–50x` = `12,04M` dòng), CSV `50x` nặng `4,38 GB` quét lọc Hà Nội mất `21,76 s` (chậm hơn Delta Lake `14,7×`, đọc nhiều hơn `88,7×`); (c) shuffle 70 cột ở `50x` vượt RAM đơn nút `16 GB`, buộc phải phân tán Spark trên cụm `48 GB` RAM.
  2. *Tại sao hiệu chỉnh CloudSim theo `wall_time_sec` thay vì lấy `total_cpu_time / 4`?* → Lấy `cpu_sec / 4` ngầm giả định mọi tác vụ tận dụng hoàn hảo 100% cả 4 lõi (phi thực tế, làm kết quả mô phỏng nhanh giả tạo); đo trực tiếp `wall_time_sec` trong container cứng 4 vCPU bảo đảm mô phỏng trung thực.
  3. *Làm sao tin được kết quả benchmark & code không có lỗi ẩn?* → Toàn bộ 8 bộ test kiến trúc cốt lõi (`47/47` test cases, gồm cả Delta `replaceWhere`, Time Travel `versionAsOf=0` và Streaming `MERGE INTO Silver`) đã chạy PASS 100% trong `105,81 s` bên trong chính container `airquality-spark:3.5.1` (xem `output/pytest_execution_log.txt`), đối chứng Spark Delta vs Pandas 59 cột đạt `< 1e-5` (max `2,29e-7`).

### Thành viên 4 — Lâm Thị Thùy Dương (`23520347`) · *Cost Analyst & Technical Writer*
- **Phạm vi nắm chắc:** Định luật Amdahl (`89,7%` tuần tự → trần speedup `1,074×` / `1,104×`), ranh giới quyết định `1x Single` vs `10x–50x Elastic`, co giãn dưới tuyến tính (`7,67×` / `37,51×`), độ nhạy 6 kịch bản (đặc biệt **GPU T4 đúng đơn giá GCP `$0,6540/h`** → Elastic rẻ hơn Single GPU `-25,30%`), lưu trữ đa tầng 14 tháng (`$3,98` ở `50x`) và quản trị FinOps.
- **Tài liệu cần đọc kỹ:** Mục 28–30 trong [ky_thuat_he_thong_giai_thich.md](ky_thuat_he_thong_giai_thich.md) + [clo5_cloud_cost_tradeoff.md](clo5_cloud_cost_tradeoff.md) + Mục 5.4.2–5.5 báo cáo.
- **3 câu cô rất dễ hỏi trực tiếp:**
  1. *Nếu `Single (1 VM)` rẻ hơn `Elastic (3 → 1)` ở CPU, sao không dùng luôn `Single`?* → Ở `1x` thì đúng là chọn `Single` (rẻ hơn 18,0% do 2 worker Elastic vướng sàn tối thiểu 60 giây/VM của GCP). Nhưng từ `10x–50x`, `Elastic` chỉ đắt hơn `+$0,0076/lần (+0,96%)` mà đổi lại: bảng Gold Delta xong sớm gấp **`2,68×`** (`34,0 → 12,7 phút`), tăng gấp **3× RAM ETL (`48 GB`)** chống OOM/Disk Spill, chạy được **Spot VM** cho 2 worker MAP, và đặc biệt khi gắn **GPU T4 đúng biểu giá (`$0,654/h`)**, Elastic Hybrid không chỉ nhanh hơn `1,517×` mà còn **rẻ hơn Single GPU tới `-25,30%`** (`$0,5099` vs `$0,6825`) vì tránh 21,3 phút GPU nằm chờ ETL!
  2. *Vì sao chi phí Elastic chỉ tăng `7,67×` ở `10x` và `37,51×` ở `50x` thay vì tăng đúng `10×` và `50×`?* → Do sàn tính tiền tối thiểu 60 giây/VM và thời gian khởi động 30 giây: ở `1x` hai worker chạy ngắn nhưng vẫn bị tính tiền tối thiểu `60 s` (mẫu số `1x` cao); lên `10x/50x`, tải vượt xa sàn 60s nên chi phí cố định được chia loãng.
  3. *Dự án kiểm soát hóa đơn đám mây dài hạn bằng những cơ chế FinOps nào?* → Lưu trữ đa tầng tự động (Hot Standard cho Silver/Gold Delta; Bronze chuyển Nearline → Cold Archive sau tháng 1, giảm giá 4× → chỉ tốn `$3,98/14 tháng` ở `50x`), Streaming chạy theo lịch `availableNow` (`-93%`), Spot VMs cho MAP workers, CUD cho tải nền, 5 nhãn GCP Labels và Budget Alerts (`50% / 80% / 100%`).

---

## 4. BẢNG 15 CON SỐ "BẤT DI BẤT DỊCH" CẢ NHÓM PHẢI NÓI KHỚP NHAU (`01/12/2026`)

| # | Hạng mục | Con số chuẩn duy nhất | Tuyệt đối KHÔNG nói nhầm số cũ |
| :---: | :--- | :--- | :--- |
| 1 | Phạm vi dữ liệu thật (`1x`) | **`11` tỉnh · `17` trạm · `01/01/2024 – 30/06/2026`** (`21.888 giờ/tỉnh`) | ~~25.512h / 280.632 dòng~~ |
| 2 | Quy mô các tầng Delta Lakehouse | Bronze `1,404 GB` (`391.805` CEM + `1,29 GB` ERA5) · Silver Delta **`240.768`** · Gold Delta **`240.240 × 70`** (`58` đặc trưng, `_delta_log/`) | ~~280.104 dòng / 49 cột / Parquet thuần~~ |
| 3 | Peak RSS đọc lưới ERA5 | **`249,62 MB`** (trên tệp NetCDF4 `1,29 GB` bằng `h5py`) | — |
| 4 | Chất lượng & Kiểm thử | `0` null · `0` PM2.5 âm · Data Diff 59 cột **`< 1e-5` (max `2,29e-7`)** · **`47/47` tests (`8` bộ cốt lõi) PASS** trong Docker (`105,81 s`) | ~~46/46 tests / Stage-then-Swap~~ |
| 5 | Gold Delta `replaceWhere` & Streaming | Delta ACID `replaceWhere` + Time Travel (`versionAsOf=0`) · Streaming **`104,62 dòng/s`**, `Watermark 6h`, **`DeltaTable.merge()`**, **`0` trùng lặp** | — |
| 6 | EDA nổi bật (`µg/m³`) | Trung bình **`28,79 µg/m³`**, vượt QCVN `>50` = **`13,05%`** (Miền Bắc **`22,87%`** vs Nam **`1,94%`**), max **`337,41`** (Quảng Ngãi), gap lớn nhất **`805h`** (Ninh Bình), mưa `≥1 mm` giảm **`-42,9%`** | ~~Đơn vị AQI / I_PM2.5~~ |
| 7 | Đầu vào mô hình (`seed = 42`) | Projection Pushdown **`50/70` cột (`-28,6%`)** qua Rust `deltalake` → **`39` đặc trưng sạch** · **`239.976`** mẫu (`48.004` Test độc lập 6 tháng) | — |
| 8 | Xếp hạng Global ANN (`+24h`) | **Hạng `#1/6`**: Test RMSE **`14,28 µg/m³`** (`+18,76%` vs Persistence `17,58`), thắng **`10/11` tỉnh** (trừ Quảng Ngãi `-2,93%`) | ~~RMSE 17,68 hoặc 22,53~~ |
| 9 | Bắt đỉnh vượt chuẩn (`>50 µg/m³`) | Peak Recall **`62,66%`** · Peak RMSE **`28,59`** (vượt RF `55,40%` và LightGBM `54,47%`) | — |
| 10 | Dự báo đa tầm nhìn (Ngày 1–7) | Cải thiện từ **`+18,88%`** (Ngày 1) lên **`+32,69%`** (Ngày 5), giữ **`+29,84%`** (Ngày 7); chuỗi `168h` cải thiện **`+25,82%`** | — |
| 11 | Spark Delta Lake vs CSV (`50x`, `12,04M` dòng) | Nén **`9,36×`** (`4,38 GB → 468,09 MB`), quét đĩa ít hơn **`88,7×`**, ETL nhanh **`2,71×`**, truy vấn Hà Nội nhanh **`14,7×`** (`21,76 s → 1,48 s`) | ~~Nén 7,21× / 40,0× / 608 MB~~ |
| 12 | Hồ sơ tải Docker 4 vCPU (Delta Lake) | `MAP` (Silver→Gold Delta): **`39,58 s` (`10,3%`)** · `REDUCE` (ANN): **`343,40 s` (`89,7%` wall-time)** → trần Amdahl **`1,074×` (3 VM) / `1,104×` (11 VM)** | ~~30,91 s / 285,04 s~~ |
| 13 | CloudSim `50x` (CPU đồng nhất `e2-standard-4`) | **Elastic (`3 → 1`)**: `η_vCPU = 93,47%`, Gold xong nhanh **`2,68×`** (`12,7` vs `34,0 phút`), chi phí **`$0,7930`** (`+0,96%` vs Single, **`-63,94%`** vs Balanced `$2,20`, **`-89,94%`** vs 11 VM `$7,88`) | ~~`$0,6512` / `$1,82` / `$6,49`~~ |
| 14 | Độ nhạy GPU T4 `50x` (đúng đơn giá GCP) | VM 0 `n1-standard-4 + T4` (`$0,654/h`) + 2 worker CPU (`$0,1472/h`): Elastic **`$0,5099`** vừa nhanh hơn **`1,517×`** (`41,3` vs `62,6 phút`) vừa **rẻ hơn Single GPU `$0,6825` tới `-25,30%`** | ~~`$0,4117` / `$0,5490`~~ |
| 15 | Lưu trữ 14 tháng & Streaming FinOps | Lưu trữ 14 tháng (`50x`): **`$3,98`** (`1x: $0,08`) · Streaming `availableNow` + Delta `MERGE`: **`~$1,77/tháng`** VM runtime (**`-93%`** vs VM 24/7 `~$26,50`) | ~~`$4,02`~~ |
