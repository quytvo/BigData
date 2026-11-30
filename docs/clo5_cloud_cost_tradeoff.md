# CLO5 — Chi phí mô phỏng và đánh đổi kiến trúc (11 tỉnh `µg/m³` · Đồng nhất `e2-standard-4` + `Parquet`)

> **Cập nhật:** 29/11/2026 — Thí nghiệm kiểm soát biến (*Controlled Experiment*): cố định loại máy ảo **`e2-standard-4`** (`4 vCPU`, `16 GB RAM`, `$0,1472/giờ`, `asia-southeast1`) và định dạng **`Parquet`** trên cả 4 cấu hình (`1`, `3`, `11`, và `3 → 1` Elastic) để cô lập thuần túy tác động của **mở rộng ngang (Horizontal Scaling)** và **tính đàn hồi (Elasticity)** theo định luật Amdahl.

Chạy `python code/simulation/analyze_cloud_costs.py` sau benchmark CloudSim Plus 8.5.7 để tạo
[`cost_comparison.csv`](../output/cloudsim_benchmark/cost_comparison.csv) (`12` kịch bản = `4` cấu hình × `3` quy mô)
và [`storage_lifecycle.csv`](../output/cloudsim_benchmark/storage_lifecycle.csv)
(`3` tầng lưu trữ × `3` quy mô).

---

## 1. Bảng cấu hình 4 cụm thử nghiệm

| Thông số | `single` (Config 1) | `balanced` (Config 2) | `max_parallel` (Config 3) | `elastic` (Config 4) |
|---|---|---|---|---|
| **Loại VM** | `e2-standard-4` | `e2-standard-4` | `e2-standard-4` | `e2-standard-4` |
| **Số VM** | `1` | `3` | `11` *(1 VM/tỉnh)* | **`3 → 1`** *(hủy 2 worker sau MAP)* |
| **Tổng vCPU** | `4` | `12` | `44` | **`12 → 4`** |
| **Tổng RAM** | `16 GB` | `48 GB` | `176 GB` | **`48 → 16 GB`** |
| **Định dạng lưu trữ** | `Parquet` | `Parquet` | `Parquet` | `Parquet` |

---

## 2. So sánh chi phí và hiệu năng (CloudSim Plus 8.5.7 — 11 tỉnh, hiệu chỉnh `wall_time_sec` 4 vCPU)

| Quy mô | Cấu hình | Số VM | Makespan | Speedup | Hiệu suất cấp phát vCPU | Compute/lần (USD) | I/O đọc (GB/lần) | Chi phí biên / phút tiết kiệm (USD) | Tổng 1 tháng ổn định + 1 lần chạy (USD) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **1x** | 1 · Single | `1` | 349,8 s | 1,00 | 84,69% | 0,014311 | 0,01342 | 0,00000 | 0,019304 |
| **1x** | 2 · Balanced | `3` | 327,8 s | 1,07 | 30,12% | 0,040235 | 0,01342 | 0,07094 | 0,045228 |
| **1x** | 3 · Max-Parallel | `11` | 318,7 s | 1,10 | 8,45% | 0,143479 | 0,01342 | 0,67926 | 0,148472 |
| **1x** | **4 · Elastic** | **`3 → 1`** | **328,0 s** | **1,07** | **72,07%** | **0,018359** | **0,01342** | **0,01113** | **0,023352** |
| **10x** | 1 · Single | `1` | 3.195,1 s | 1,00 | 92,74% | 0,130681 | 0,13442 | 0,00000 | 0,180608 |
| **10x** | 2 · Balanced | `3` | 2.994,9 s | 1,07 | 32,98% | 0,367509 | 0,13442 | 0,07096 | 0,417436 |
| **10x** | 3 · Max-Parallel | `11` | 2.911,9 s | 1,10 | 9,25% | 1,310203 | 0,13442 | 0,68190 | 1,360130 |
| **10x** | **4 · Elastic** | **`3 → 1`** | **2.995,0 s** | **1,07** | **90,93%** | **0,133339** | **0,13442** | **0,00080** | **0,183266** |
| **50x** | 1 · Single | `1` | 15.849,0 s | 1,00 | 93,48% | 0,648089 | 0,67210 | 0,00000 | 0,897721 |
| **50x** | 2 · Balanced | `3` | 14.851,2 s | 1,07 | 33,25% | 1,821845 | 0,67210 | 0,07058 | 2,071477 |
| **50x** | 3 · Max-Parallel | `11` | 14.437,6 s | 1,10 | 9,33% | 6,493892 | 0,67210 | 0,67770 | 6,743524 |
| **50x** | **4 · Elastic** | **`3 → 1`** | **14.851,3 s** | **1,07** | **93,04%** | **0,651196** | **0,67210** | **0,00019** | **0,900828** |

---

## 3. Phân tích định luật Amdahl & Đánh đổi chi phí

- Trên môi trường đo chuẩn 4 vCPU Docker (`workload_profile.csv`), **`90,2%`** thời gian thực thi (`285,04 s / 315,95 s` wall-time; tương ứng `95,3%` tổng CPU core-seconds) tập trung vào 1 tác vụ `ANN_FULL_TRAIN` đơn nút, trong khi 11 tác vụ `MAP` chiếm `9,8%` (`30,91 s`). Định luật Amdahl giới hạn speedup lý thuyết khi tăng từ `1` lên `3` và `11` máy `e2-standard-4` lần lượt là **`1,07×`** và **`1,10×`** — khớp tuyệt đối với kết quả mô phỏng CloudSim Plus 8.5.7!
- **Lãng phí của cụm tĩnh (`Balanced` & `Max-Parallel`):** Ở quy mô `50x`, tăng cụm tĩnh từ `1 → 3` VM rút ngắn `16,6 phút` (`1,07×`) nhưng chi phí vọt gấp **`2,81×`** (`$0,648 → $1,822`, hiệu suất cấp phát vCPU tụt xuống `33,25%`); tăng lên `11` VM chỉ nhanh hơn `1,10×` (`23,5 phút`) nhưng chi phí vọt gấp **`10,02×`** (`$6,494`, hiệu suất cấp phát vCPU tụt xuống chỉ **`9,33%`** vì 10/11 VM ngồi chơi!).
- **Ưu thế tuyệt đối của `Config 4 (Elastic 3 → 1)`:** Đạt đúng tốc độ của `Balanced` (tiết kiệm **`16,6 phút`** ở `50x`) nhưng chi phí chỉ **`$0,651196`** — chỉ nhỉnh hơn `Single` đúng **`$0,0031` (`+0,48%`)**, **rẻ hơn `64,3%`** so với `Balanced` và **rẻ hơn `90,0%`** so với `Max-Parallel (11 VM)`, với hiệu suất cấp phát vCPU đạt **`93,04%`** và chi phí biên chỉ **`$0,00019 / phút tiết kiệm`**!

---

## 4. Chi phí lưu trữ vòng đời 14 tháng & Nhánh bổ sung

- **Lưu trữ 14 tháng (`storage_lifecycle.csv`):**
  - `1x`: Hot Standard `$0,001483/tháng` (`0,074 GB` Silver+Gold) + Bronze Nearline tháng 1 `$0,014037` + Archive 13 tháng `$0,003509/tháng` (`1,404 GB` TEDP+ERA5) → Tổng 14 tháng: **`$0,080424`** (`10x: $0,804252`, `50x: $4,021256`).
- **Đo bổ sung riêng Phần 2 (`Bronze → Silver`, `bronze_to_silver_profile.csv`):** `29,99 s` wall · `110,34 s` CPU (`8,5%` tổng tải) · `2.119,5 MB` Peak RSS → cộng thêm `$0,001128` (`1x`) đến `$0,056396` (`50x`) khi chạy chung cụm.
- **Nhánh Streaming (`spark_streaming_ingest.py`):** Scheduled `availableNow=True` (`~$1,77/tháng`) tiết kiệm **`~93%`** so với Always-On 24/7 (`~$26,50/tháng`).
- **Lưu ý phạm vi:** Bronze API Crawl bị giới hạn bởi *Network/Rate-Limit* nên không đưa vào CPU-scaling; mạng nội vùng `asia-southeast1` cùng zone có phí `$0` (giới hạn trên khác zone `$0,01/GiB` được ghi nhận riêng ở cột `cross_zone_io_usd_upper`).

---

## 5. Quản trị Chi phí Cloud (Cost Governance & GCP Pricing Models)

Để hoàn thiện mô hình vận hành **FinOps** trên Google Cloud (`asia-southeast1`):

1. **Chiến lược định giá nâng cao (GCP Pricing Models):**
   - **Preemptible / Spot VMs (giảm `60%–80%`):** Phù hợp cho 2 worker VM ở pha `MAP` (`Silver → Gold`) trong `Config 4 (Elastic)` vì tác vụ MAP có tính idempotent (chạy lại an toàn nếu bị thu hồi).
   - **Committed Use Discounts (CUD 1–3 năm, giảm tới `57%`):** Áp dụng cho VM nền cố định nếu mở rộng hệ thống lên vận hành 24/7 ở quy mô sản xuất nhiều năm.
   - **Sustained Use Discounts (tự động giảm tới `30%`):** Tự kích hoạt nếu VM chạy liên tục >25% số giờ trong tháng.
2. **Quy ước gắn nhãn phân bổ chi phí (GCP Labels / Tagging Strategy):**
   - Mọi VM, GCS Bucket và Persistent Disk đều gắn đủ 5 nhãn chuẩn: `project=airquality-lakehouse`, `env=prod`, `layer=bronze|silver|gold|serving`, `workload=batch-etl|ann-train|streaming`, `owner=bigdata-team` — cho phép tách bạch hóa đơn từng tầng trên GCP Billing Export.
3. **Cảnh báo ngân sách & Phát hiện bất thường (Budget Alerts & Anomaly Detection):**
   - Thiết lập **GCP Cloud Billing Budget Alerts** theo 3 ngưỡng **`50%` / `80%` / `100%`** ngân sách tháng, kèm phát hiện bất thường chi phí (Cost Anomaly Detection) để chặn sớm tình huống VM bị quên tắt sau phiên chạy Batch hoặc truy vấn quét nhầm file Bronze Archive.

---

## 6. Chi phí phụ (Boot Disk, GCS Ops) & Phân tích Độ nhạy (`sensitivity_analysis.csv`)

1. **Chi phí phụ Compute Engine & GCS (`cost_comparison.csv`):**
   - **Persistent Boot Disk (`pd-balanced` 30 GB/VM @ `$0,11/GB-tháng`):** ở `50x`, `Single` tốn `$0,019903`, `Elastic` tốn `$0,019998`, `Balanced` tốn `$0,055949`, `Max-Parallel (11 VM)` tốn `$0,199429` (~3,1% chi phí VM).
   - **GCS Class A/B Operations:** `$0,000008/lần chạy` (không đáng kể nhờ nén 1 file Parquet/tỉnh).
2. **Phân tích Độ nhạy ở quy mô `50x` (`sensitivity_analysis.csv`, hiệu chỉnh theo `wall_time_sec` 4 vCPU thực đo):**
   - **Single vs. Elastic (Pareto):** `Elastic (3 → 1)` rút ngắn **`997,7 giây` (~16,6 phút)** so với `Single` (`15.848,6s → 14.850,9s`) với mức tăng chi phí chỉ **`+$0,0031` (`+0,47%`)**, đồng thời rẻ hơn `Balanced` **`64,3%`**.
   - **Độ nhạy thời gian khởi động (`boot = 0s / 30s / 60s`):** Chênh lệch chi phí `Elastic vs. Single` chỉ dao động từ **`+0,09%`** (`boot=0s`) đến **`+0,85%`** (`boot=60s`).
   - **Độ nhạy mạng Cross-Zone (`cross_zone_io_usd_upper = $0,02585`):** Ngay cả ở cận trên khác zone, `Elastic` vẫn rẻ hơn `Balanced` **`63,4%`**.
   - **Độ nhạy tăng tốc pha huấn luyện (`5×` CPU thuật toán vs. `10×` GPU NVIDIA T4 có cộng đúng đơn giá GCP `asia-southeast1`):**
     - *Tăng tốc `5×` thuần CPU (`$0,1472/h`, ví dụ LightGBM / tối ưu thuật toán):* `Elastic` tăng tốc `1,289×` (`4.447,1s → 3.449,4s`), phụ phí `+$0,0031` (`+1,69%`), tiết kiệm `-56,30%` so với `Balanced`.
     - *Tăng tốc `10×` trên GPU NVIDIA T4 (`n1-standard-4` `$0,234/h` + `1× T4` `$0,420/h` = **`$0,6540/h`** cho VM 0, 2 worker `MAP` giữ `e2-standard-4` `$0,1472/h`):* `Elastic` không chỉ chạy nhanh hơn **`1,493×`** (`50,4 phút → 33,7 phút`) mà còn **RẺ HƠN `Single GPU` tới `-25,00%`** (`$0,4117` so với `$0,5490`, tiết kiệm `$0,1372/lần`) và rẻ hơn `Balanced` hỗn hợp (`$0,5335`) **`-22,82%`**, vì giải phóng 16,6 phút GPU nằm chờ trong pha Spark ETL!
