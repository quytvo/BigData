> **[Archival / Earlier-Iteration Note]** This document was authored during an earlier development iteration (some figures or early I_PM2.5 / 25,512h / 49-feature references may reflect pre-freeze milestones). For the verified **29/11/2026 final metrics (µg/m³, 240,768 Silver rows, Global ANN RMSE = 14.28 µg/m³, and CloudSim Plus 8.5.7 CLO5 results)**, refer to [README.md](../README.md), [docs/experimental_log.md](experimental_log.md), [docs/clo5_cloud_cost_tradeoff.md](clo5_cloud_cost_tradeoff.md), and [docs/ky_thuat_he_thong_giai_thich.md](ky_thuat_he_thong_giai_thich.md).

# TÀI LIỆU BÀN GIAO CẤU HÌNH PIPELINE & ĐỀ XUẤT MỞ RỘNG CLOUDSIM (GỬI BẢO)

> **Ngày cập nhật:** 25/11/2026  
> **Người nhận:** Bảo (Phụ trách đo tải, mô phỏng hạ tầng CloudSim Plus 8.5.7 & phân tích chi phí CLO5)  
> **Mục đích:** Cung cấp đầy đủ cấu hình mới nhất của hệ thống sau khi hoàn thiện **(Tối ưu PySpark Lakehouse)**, **(Structured Streaming + Watermark 6h)** và **tối ưu Optuna cho Global ANN**, kèm phân tích điểm nghẽn hiện tại và đề xuất các cấu hình VM mới phù hợp hơn để đưa vào CloudSim.

---

## 1. Tóm tắt các thay đổi lớn so với mốc đo CloudSim cũ (`19/11/2026`)

Bộ số liệu CloudSim hiện có trong `output/cloudsim_benchmark/` (`workload_profile.csv`, `storage_benchmark.csv`, `cloudsim_results.csv`, `cost_comparison.csv`) được đo ngày **19/11/2026**. Kể từ đó, pipeline đã có **4 thay đổi cốt lõi** ảnh hưởng trực tiếp tới workload, dung lượng lưu trữ và thiết kế cụm VM:

| Hạng mục | Mốc đo CloudSim cũ (`19/11`) | Trạng thái Pipeline hiện tại (`25/11`) | Tác động đến CloudSim / CLO5 |
| :--- | :--- | :--- | :--- |
| **Phạm vi dữ liệu Batch** | `9` tỉnh lõi × `25.512` giờ (`229.608` dòng) | **`11` tỉnh** × `21.888` giờ (`01/01/2024 → 30/06/2026`, `240.768` Silver / `240.240` Gold) | Số tác vụ MAP thực tế là **11 tỉnh** (có thể giữ 9 tỉnh hoặc mở rộng lên 11 tỉnh cho khớp tuyệt đối). |
| **Tối ưu PySpark ETL (Gói A)** | `49` cột Gold + Pandas tính bù `9` cột lúc train; chưa có `Broadcast`, chưa ép `1` file/tỉnh | **`70` cột Gold (`58` đặc trưng) tính 100% trên Pure Catalyst**; `F.broadcast(members_meta)`; `repartition().sortWithinPartitions()`; `TIMESTAMP_MICROS (INT64)`; `Observation API` (0 lượt `.count()` phụ) | Mỗi tỉnh chỉ còn **đúng 1 file Parquet Snappy** (triệt tiêu *Small Files*) và bật **Min/Max Row-Group Data Skipping**; giảm I/O & thời gian nạp dữ liệu cho pha ANN. |
| **Mô hình Global ANN (sau Optuna)** | Residual MLP `64×3`, ReLU, LayerNorm, `dropout=0.20`, `batch_size=128` (`182,7s` wall / `726,9s` CPU ở 45 epochs) | Residual MLP **`128×2`**, GELU, BatchNorm, `dropout=0.40`, `batch_size=256`, **Peak-Weighted Wrapped Huber** + **Pha 2B Direct Multi-Horizon (`+24h..+168h`)** (`~155s` wall end-to-end trên CPU) | Batch size lớn hơn (`256`) và kiến trúc `128×2` hội tụ sớm hơn, nhưng có thêm Pha 2B huấn luyện 7 đầu dự báo đa chân trời. |
| **Nhánh Realtime (Gói B)** | Chưa có | Đã bổ sung **`code/lakehouse/spark_streaming_ingest.py`** (File-Stream + **Watermark 6h** + Tumbling Window 1h + State Store + Checkpoint) | Bổ sung bài toán chi phí hạ tầng cho **nhánh Streaming (Velocity)** bên cạnh nhánh Batch. |

---

## 2. Thông số thực tế hiện tại làm đầu vào cho CloudSim & CLO5

### 2.1. Dung lượng lưu trữ thực đo trên đĩa (quy mô `1x`)
Bảo dùng bảng này để đối chiếu/cập nhật trong `code/simulation/analyze_cloud_costs.py`:

| Tầng Lakehouse | Đường dẫn thực tế | Số file | Dung lượng (`1x`) | Khuyến nghị tầng GCP Storage |
| :--- | :--- | :---: | :---: | :--- |
| **Bronze — Quan trắc thô** | `lakehouse_storage/bronze/tedp_raw_monthly/` | `47` | **`112,13 MB`** | Warm Nearline (tháng 1) → Cold Archive (tháng 2–14) |
| **Bronze — Khí tượng ERA5** | `lakehouse_storage/bronze/era5_cds_blh/` | `1` | **`1.226,59 MB`** (`1,23 GB`) | Warm Nearline (tháng 1) → Cold Archive (tháng 2–14) |
| **Silver — Cấp trạm** | `lakehouse_storage/silver/tedp_station/` | `34` | `10,94 MB` | Hot Standard (hoặc xóa trung gian nếu chỉ giữ cấp tỉnh) |
| **Silver — Cấp tỉnh (TEDP)** | `lakehouse_storage/silver/tedp_province/` | `11` Parquet *(+CRC)* | **`7,33 MB`** | Hot Standard (`$0,020/GB/tháng`) |
| **Silver — Thời tiết tỉnh** | `lakehouse_storage/silver/weather_province/` | `11` Parquet *(+CRC)* | **`7,48 MB`** | Hot Standard (`$0,020/GB/tháng`) |
| **Gold — 70 cột Feature Store** | `lakehouse_storage/gold/global_ann_features/` | `11` Parquet *(+CRC)* | **`52,11 MB`** | Hot Standard (`$0,020/GB/tháng`) |
| **Streaming — Realtime Silver** | `lakehouse_storage/streaming/silver_province_realtime/` | `11` phân vùng | `0,013 MB` *(demo)* | Hot Standard + Checkpoint nhỏ trên GCS |

> **Lưu ý:** So với mốc cũ, Gold tăng từ ~`42 MB` (9 tỉnh, 49 đặc trưng) lên **`52,11 MB`** (11 tỉnh, 70 cột — đã tích hợp sẵn 9 đặc trưng mở rộng trên Spark Catalyst).

### 2.2. Đặc trưng tải tính toán của 3 pha workload

| Pha Workload | Loại tác vụ | Tính song song | Đặc điểm CPU / RAM (thực đo `1x`) | Ghi chú cho CloudSim |
| :--- | :--- | :--- | :--- | :--- |
| **Pha 1: Batch ETL (`MAP`)** | PySpark Silver → Gold (`11` tỉnh) | **Song song hoàn toàn** theo từng tỉnh (`11` phân vùng độc lập) | Rất nhẹ: **~`3,1s` CPU / tỉnh** (~`34s` tổng 11 tỉnh, chỉ chiếm **`~4%`** tổng CPU toàn pipeline); RSS ~`1,4 GB` | Tận dụng tốt nhiều Worker VM nhỏ (`e2-standard-4`), I/O cực nhỏ nhờ Parquet Partition Pruning (`~0,8 MB/tỉnh`). |
| **Pha 2: Huấn luyện Global ANN (`REDUCE`)** | PyTorch Residual MLP `128×2` + Pha 2B Direct 7 ngày | **Tập trung trên 1 node** (chạy sau khi toàn bộ MAP xong) | Rất nặng: **~`700–730s` CPU** (chiếm **`~96%`** tổng CPU toàn pipeline!); RSS đỉnh ~`1,8–2,0 GB` | **Điểm nghẽn Amdahl chính!** Chạy đa luồng PyTorch trên CPU hoặc tăng tốc mạnh nếu chuyển sang GPU/C2. |
| **Pha 3: Streaming Ingest (Gói B)** | Spark Structured Streaming + Watermark 6h (`spark_streaming_ingest.py`) | Micro-batch nhẹ theo giờ hoặc liên tục 24/7 | Rất nhẹ: `shuffle_partitions=4`, RAM `< 1,5 GB`, State Store tự giải phóng sau 6h | **Không dùng Makespan 1 lần chạy** như Batch; tính chi phí theo mô hình *Always-On VM* vs *Scheduled `availableNow`*. |

### 2.3. Cấu hình siêu tham số mô hình chốt hiện tại (`code/training/train_global_ann.py`)
Để `work_load.py` đo đúng tải mô hình mới nhất:
- `hidden_dim = 128`, `n_layers = 2`, `station_emb_dim = 8`, `activation = "gelu"`, `norm_type = "batchnorm"`
- `dropout = 0.40`, `batch_size = 256`, `learning_rate = 0.00275`, `weight_decay = 1.58e-5`
- `huber_delta = 25.0`, `peak_threshold = 50.0`, `peak_alpha = 0.10`, `peak_beta = 0.30`
- Số đặc trưng đầu vào: **`39` đặc trưng sạch** (lọc đa cộng tuyến từ 58 đặc trưng Gold) + `Station Embedding (8d)`.
- **Kết quả kiểm chuẩn mới nhất (`Test 31/12/2025 → 30/06/2026`):** `Test RMSE = 22,53` (`+19,42%` vs Persistence `27,96`, `R² = 0,652`), Direct Multi-Horizon Ngày 1..7 cải thiện `+19,69% → +32,72%`, hạng **#1/6 mô hình** (vượt Vanilla MLP, Random Forest, LightGBM, Ridge, Persistence).

---

## 3. Phân tích điểm nghẽn trong 3 cấu hình CloudSim hiện tại

Từ `output/cloudsim_benchmark/cloudsim_results.csv`, có **2 vấn đề kiến trúc rõ rệt** mà Bảo nên khai thác để bài phân tích CLO5 sâu sắc hơn hẳn:

1. **Lãng phí cực lớn do giữ cụm tĩnh (Static Cluster) trong suốt pha `REDUCE`:**
   - Vì `96,2%` tải CPU nằm ở 1 tác vụ `ANN_FULL_TRAIN` chạy trên **1 VM duy nhất**, việc giữ toàn bộ cụm sống đến hết pha ANN khiến:
     - **Config 2 (`3 × e2-standard-4`):** `2/3` VM ngồi không trong `96%` thời gian → Hiệu suất CPU chỉ **`29,2% – 34,1%`**.
     - **Config 3 (`9 × c2-standard-8`):** **`8/9` VM (`64/72 vCPU`) ngồi không** trong `96%` thời gian → Hiệu suất CPU tụt xuống **`8,6% – 11,4%`**, chi phí đội gấp **`4,65 – 5,31 lần`** Config 2!
2. **Giả định `c2_core_factor = 1.0` đang làm lệch so sánh dòng `C2` vs `E2`:**
   - Hiện tại `c2-standard-8` (`$0,4578/h`, Compute-Optimized Cascade Lake/AVX-512) bị gán cùng tốc độ đơn nhân (`1.000 MIPS/vCPU`) với `e2-standard-2` (`$0,0736/h`). Cần kiểm tra độ nhạy với `c2_core_factor = 1.25 – 1.40` để kết luận chọn cấu hình không bị hội đồng phản biện.

---

## 4. Đề xuất các cấu hình CloudSim mới & Kịch bản bổ sung cho Bảo

Bảo giữ nguyên **Config 1, 2, 3** làm nhóm đối chứng (Static Cluster) và cân nhắc bổ sung **2 cấu hình kiến trúc hiện đại + 2 phân tích mở rộng** sau:

### 4.1. Cấu hình đề xuất mới (Batch Pipeline)

| Cấu hình đề xuất | Mô tả hạ tầng VM | Cơ chế vận hành trong CloudSim | Mục tiêu chứng minh trong báo cáo CLO5 |
| :--- | :--- | :--- | :--- |
| **Config 4: Elastic / Ephemeral Cluster** *(Ưu tiên #1 — Rất nên thêm!)* | Pha MAP: **`3 × e2-standard-4`** (hoặc `11 × e2-standard-2`)<br>Pha REDUCE: **Tắt toàn bộ Worker**, chỉ giữ **`1 × e2-standard-4`** (hoặc `1 × c2-standard-8`) chạy ANN | Ngay khi tác vụ MAP cuối cùng kết thúc, broker hủy (destroy) các Worker VM thay vì giữ sống đến hết pha ANN. | Giải quyết triệt để điểm nghẽn Amdahl: giữ tốc độ ngang Config 2/3 nhưng **giảm `60%–80%` chi phí compute**, nâng hiệu suất CPU từ `~11%` lên **`>70%`**! |
| **Config 5: Heterogeneous / Spot-Worker + Compute-Optimized Reduce** *(Ưu tiên #2)* | Pha MAP: **`3 × e2-standard-4 (Spot VM, giảm ~65% giá)`**<br>Pha REDUCE: **`1 × c2-standard-8`** (On-Demand, `c2_core_factor = 1.3`) | Tách bạch loại máy theo tính chất workload: MAP chịu lỗi tốt dùng Spot giá rẻ; REDUCE nặng tính toán dùng `C2` (hoặc mô phỏng thêm 1 nhánh **GPU T4** ở quy mô `50x`). | Minh họa tư duy FinOps thực chiến trên Cloud: dùng đúng loại tài nguyên cho từng pha (ETL vs Deep Learning). |

### 4.2. Hai phân tích bổ sung nhẹ nhưng rất "ăn điểm"
1. **Phân tích độ nhạy `c2_core_factor` (Sensitivity Analysis):**
   - Dùng ngay tham số sẵn có `--c2-core-factor` trong `code/simulation/run_cloudsim_benchmark.py` để chạy so sánh `c2_core_factor = 1.0` vs `1.3`.
   - Kiểm chứng xem ở mức `1.3`, Config 3 (Static) vẫn đắt hơn bao nhiêu và **Config 4/5 (Elastic + C2 cho riêng pha ANN)** tiết kiệm hơn ra sao.
2. **Bổ sung bảng dự toán nhánh Streaming (Gói B — Velocity) vào `clo5_cloud_cost_tradeoff.md`:**
   - So sánh 2 phương án vận hành `code/lakehouse/spark_streaming_ingest.py` trên GCP:
     - **Phương án B1 — Always-On 24/7 (`1 × e2-small` hoặc `e2-medium`):** Luôn mở, độ trễ giây/phút, chi phí cố định ~`$12 – $24 / tháng`.
     - **Phương án B2 — Scheduled Micro-Batch (`trigger(availableNow=True)` chạy mỗi giờ, mất ~`1–2 phút/lần`):** Tận dụng đúng cơ chế `availableNow=True` + Checkpoint + Watermark 6h đã viết sẵn trong `spark_streaming_ingest.py` → tổng thời gian bật VM chỉ ~`24 giờ/tháng` thay vì `720 giờ/tháng`, **giảm ~`90%` chi phí** mà vẫn xử lý chuẩn dữ liệu đến trễ 6 giờ!

---

## 5. Checklist thực thi & Lệnh đồng bộ cho Bảo

Nếu Bảo chạy lại đo tải để đồng bộ 100% với bản pipeline `25/11` (11 tỉnh + Gói A + Optuna):

```bash
# 1. Build/kiểm tra Docker Spark 3.5.1
docker build -f Dockerfile.spark -t airquality-spark:3.5.1 .

# 2. Đo lại Process-Tree CPU & RAM trên Gold/ANN mới nhất (có thể mở rộng lên 11 tỉnh)
docker run --rm -m 8g --cpus 4 -v "${PWD}:/workspace" -w /workspace airquality-spark:3.5.1 python3 work_load.py --epochs 80

# 3. Đo lại thông lượng CSV vs Parquet (1x / 10x / 50x) sau tối ưu Gói A (1 file/tỉnh + TIMESTAMP_MICROS)
docker run --rm -m 8g --cpus 4 -v "${PWD}:/workspace" -w /workspace airquality-spark:3.5.1 python3 code/simulation/measure_storage.py

# 4. Chạy CloudSim Plus 8.5.7 (gồm cả cấu hình Elastic mới + độ nhạy c2_core_factor)
python code/simulation/run_cloudsim_benchmark.py --c2-core-factor 1.0
python code/simulation/run_cloudsim_benchmark.py --c2-core-factor 1.3

# 5. Tổng hợp lại bảng chi phí Compute + Storage + Streaming (CLO5)
python code/simulation/analyze_cloud_costs.py
```

### Danh sách tệp tham chiếu chính cho Bảo
- **ETL & Streaming (Gói A + B):**
  - `code/lakehouse/build_lakehouse_spark.py`
  - `code/lakehouse/spark_sync_province.py`
  - `code/lakehouse/spark_feature_engineering.py`
  - `code/lakehouse/spark_streaming_ingest.py`
- **Huấn luyện & Benchmark AI:**
  - `code/training/train_global_ann.py`
  - `code/training/benchmark_baselines.py`
  - `output/global_ann_4y/metrics.json` & `output/global_ann_4y/baseline_comparison.csv`
- **CloudSim & CLO5 hiện tại:**
  - `work_load.py`
  - `code/simulation/measure_storage.py`
  - `code/simulation/run_cloudsim_benchmark.py`
  - `code/simulation/analyze_cloud_costs.py`
  - `docs/cloudsim_benchmark.md` & `docs/clo5_cloud_cost_tradeoff.md`
