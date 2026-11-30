> **[Archival / Earlier-Iteration Note]** This document was authored during an earlier development iteration (some figures or early I_PM2.5 / 25,512h / 49-feature references may reflect pre-freeze milestones). For the verified **29/11/2026 final metrics (µg/m³, 240,768 Silver rows, Global ANN RMSE = 14.28 µg/m³, and CloudSim Plus 8.5.7 CLO5 results)**, refer to [README.md](../README.md), [docs/experimental_log.md](experimental_log.md), [docs/clo5_cloud_cost_tradeoff.md](clo5_cloud_cost_tradeoff.md), and [docs/ky_thuat_he_thong_giai_thich.md](ky_thuat_he_thong_giai_thich.md).

# BẢNG MÔ TẢ DỮ LIỆU HỆ THỐNG DỰ BÁO BỤI MỊN PM2.5

Tài liệu này cung cấp hồ sơ mô tả đầy đủ về nguồn dữ liệu, cấu trúc các tầng lưu trữ Medallion Lakehouse, phạm vi không gian–thời gian của 11 tỉnh thành, từ điển chi tiết 39 đặc trưng đầu vào, cơ chế phân chia tập huấn luyện–kiểm định–kiểm thử và các chỉ số kiểm toán chất lượng dữ liệu.

---

## 1. Tổng quan nguồn dữ liệu và các tầng lưu trữ (Medallion Lakehouse)

| Tầng dữ liệu / Thành phần | Nguồn gốc & Vai trò | Định dạng lưu trữ | Phạm vi thời gian | Quy mô thực tế | Ghi chú chất lượng |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Nguồn 1: Quan trắc mặt đất (CEM/TEDP)** | API Cục Kiểm soát Ô nhiễm Môi trường Quốc gia — dữ liệu thực đo theo giờ | Dữ liệu thô phân vùng theo tháng & gộp tổng tại tầng Bronze (CSV) | `16/02/2023` → `07/11/2026` | `474.286` dòng thô (`28` trạm thuộc `14` tỉnh) | Chỉ giữ 3 chỉ số cốt lõi (`PM2.5`, `PM10`, `AQI`); loại bỏ các khí phụ nhiều khuyết thiếu (`NO2`, `SO2`, `O3`, `CO`). |
| **Nguồn 2: Khí tượng tái phân tích (Open-Meteo ERA5)** | Dữ liệu khí tượng bề mặt và tầng biên khí quyển theo giờ đồng bộ tọa độ trạm/tỉnh | Tầng Silver khí tượng (Parquet nén Snappy) | `01/01/2024` → `30/06/2026` (Silver) / `11/12/2023` → `07/11/2026` (nguồn 4 năm) | `240.768` dòng (Silver) / `280.632` dòng (nguồn đầy đủ 11 tỉnh) | Gồm đúng 8 biến khí tượng vật lý, tốc độ gió chuẩn hóa về đơn vị `m/s`, bổ sung đầy đủ chiều cao lớp biên khí quyển (BLH). |
| **Tầng Silver cấp trạm** | Dữ liệu quan trắc đã lọc ngưỡng vật lý QCVN 05:2023 và gắn cờ khuyết thiếu | Parquet nén Snappy, phân vùng theo tỉnh | `2023` → `2026` | `440.012` dòng sạch cấp trạm | Lọc giá trị ngoài biên hợp lý (`PM2.5`: 0–500, `PM10`: 0–600, `AQI`: 0–500); nội suy tuyến tính giới hạn tối đa 3 giờ. |
| **Tầng Silver cấp tỉnh** | Tổng hợp trung bình các trạm đo thật đạt độ phủ `≥ 80%` về 11 nút tỉnh | Parquet nén Snappy, phân vùng theo tỉnh | `01/01/2024 00:00` → `30/06/2026 23:00` | `240.768` dòng (`11` tỉnh × `21.888` giờ) | Phục vụ suy luận dự báo trực tiếp 168 giờ cho 11 tỉnh; khớp 1-1 tuyệt đối với bảng khí tượng Silver. |
| **Tầng Gold Feature Store** | Kho đặc trưng không–thời gian tổng hợp (tính sẵn 100% bằng PySpark Catalyst, gồm cả 9 đặc trưng mở rộng & 6 biến quỹ đạo 24h) | Parquet nén Snappy, chuẩn `INT64/TIMESTAMP_MICROS`, phân vùng 1 tệp/tỉnh đã sắp xếp tăng dần theo thời gian | `01/01/2024` → `30/06/2026` (bản dựng Spark mới nhất) | `240.240` dòng × `70` cột (`264` giá trị rỗng ở `pm25_lag48` tại 24h đầu mỗi tỉnh; `0` giá trị khuyết ở 69 cột còn lại) | Kích hoạt Parquet Row-Group Min/Max Data Skipping (`has_min_max=True`); kiểm toán In-Flight qua Spark 3.5 Observation API và Data Diff 59/59 cột sai số tối đa `2,21 × 10⁻⁶`. |
| **Tầng Serving (Đầu ra dự báo 168h)** | Kết quả dự báo đa tầm nhìn trực tiếp 1 → 168 giờ cho từng tỉnh | 11 tệp CSV (mỗi tỉnh 1 tệp) | 7 ngày liên tiếp (`168` mốc giờ/tỉnh) | `1.848` dòng tổng cộng (`11` tỉnh × `168` giờ) | Gồm nồng độ thực đo đối chiếu, dự báo mô hình, đường cơ sở gốc, phân mức chất lượng không khí và vi khí hậu. |

> **Lưu ý về bản chất và đơn vị biến mục tiêu:** Trường `pm25` thu thập từ hệ thống CEM/TEDP (`PM205`) là **Chỉ số chất lượng không khí thành phần của bụi mịn PM2.5** theo Quyết định 1459/QĐ-TCMT (thang điểm `0–500`, không thứ nguyên, thường hiển thị kèm ký hiệu tham chiếu trên báo cáo chất lượng không khí).

---

## 2. Phạm vi không gian: Danh sách 11 tỉnh/thành phố và 17 trạm thành viên

Các tỉnh được lựa chọn phải đạt tiêu chí độ phủ quan trắc thực đo `PM2.5 ≥ 80%` trong cửa sổ gần 3 năm (loại bỏ 3 tỉnh lắp đặt muộn trong năm 2026 là Thái Nguyên, Quảng Ninh và một khu vực lẻ của TP.HCM để bảo đảm tính liên tục của chuỗi thời gian).

| STT | Tỉnh/Thành phố | Mã nút cấp tỉnh | Số trạm gộp | Vùng khí hậu | Tọa độ trọng tâm (Vĩ độ, Kinh độ) | Độ phủ đo thật PM2.5 |
| :---: | :--- | :--- | :---: | :--- | :---: | :---: |
| 1 | **Đà Nẵng** | `PROV_DA_NANG` | 2 | Duyên hải Nam Trung Bộ | `15,8122 ; 108,3231` | `99,9%` |
| 2 | **Bắc Ninh** | `PROV_BAC_NINH` | 1 | Đồng bằng sông Hồng | `21,3015 ; 106,2260` | `99,8%` |
| 3 | **Hưng Yên** | `PROV_HUNG_YEN` | 2 | Đồng bằng sông Hồng | `20,5598 ; 106,2012` | `99,7%` |
| 4 | **TP. Hồ Chí Minh** | `PROV_HCM` | 4 | Đông Nam Bộ | `10,7633 ; 106,8421` | `99,4%` |
| 5 | **Hà Nội** | `PROV_HA_NOI` | 2 | Đồng bằng sông Hồng | `21,0042 ; 105,8183` | `99,4%` |
| 6 | **Quảng Ngãi** | `PROV_QUANG_NGAI` | 1 | Duyên hải Nam Trung Bộ | `15,1210 ; 108,8041` | `99,3%` |
| 7 | **Lâm Đồng** | `PROV_LAM_DONG` | 1 | Tây Nguyên | `11,9527 ; 108,4298` | `99,1%` |
| 8 | **Tây Ninh** | `PROV_TAY_NINH` | 1 | Đông Nam Bộ | `10,5391 ; 106,4045` | `98,2%` |
| 9 | **Gia Lai** | `PROV_GIA_LAI` | 1 | Tây Nguyên | `13,7851 ; 109,2198` | `98,1%` |
| 10 | **Ninh Bình** | `PROV_NINH_BINH` | 1 | Đồng bằng sông Hồng | `20,5360 ; 105,9165` | `96,1%` |
| 11 | **Hải Phòng** | `PROV_HAI_PHONG` | 1 | Đồng bằng sông Hồng | `20,9381 ; 106,3357` | `84,8%` |

---

## 3. Từ điển chi tiết 39 đặc trưng đầu vào và biến mục tiêu

Toàn bộ các biến đa cộng tuyến tuyệt đối (như sai phân 1 giờ, độ hụt điểm sương tuyến tính, giờ/thứ rời rạc, hướng gió góc độ nhảy bậc, mã hóa One-Hot rời rạc theo trạm và nhóm thứ trong tuần gây quá khớp) đã được loại bỏ. Dưới đây là đúng **39 đặc trưng đầu vào sạch** đưa vào mô hình (kết hợp cùng vector nhúng định danh trạm 8 chiều):

| Nhóm đặc trưng | Số lượng | Tên biến / Nhóm biến | Mốc thời gian tham chiếu | Đơn vị / Thang đo | Vai trò vật lý & thống kê | Tỷ trọng đóng góp (Gradient × Input) |
| :--- | :---: | :--- | :--- | :--- | :--- | :---: |
| **1. Độ trễ PM2.5 quá khứ** | 7 | Độ trễ tại `0h, 1h, 3h, 6h, 12h, 24h, 48h` | Tại mốc gốc $t$ trở về trước | Thang AQI thành phần (`0–500`) | Nắm bắt tính quán tính, tự hồi quy ngắn hạn và chu kỳ lặp lại 1–2 ngày của bụi mịn; riêng giá trị tại $t$ đóng vai trò neo quán tính chính. | Thuộc nhóm Ô nhiễm (`62,44%`) |
| **2. Trung bình trượt & Biến động PM2.5** | 4 | Trung bình trượt `6h`, `24h`; chênh lệch `24h`; độ lệch chuẩn `24h` | Cửa sổ quá khứ kết thúc tại $t$ | Thang AQI thành phần (`0–500`) | Phản ánh mức nền ô nhiễm theo mùa, xu hướng tăng/giảm trong 1 ngày gần nhất và mức độ dao động ngày–đêm. | Thuộc nhóm Ô nhiễm (`62,44%`) |
| **3. Chỉ số ô nhiễm đồng hành** | 2 | Nồng độ `PM10` và chỉ số `AQI` tổng hợp tại mốc gốc | Tại mốc gốc $t$ | `0–600` (`PM10`), `0–500` (`AQI`) | Bổ sung thông tin về tỷ lệ bụi thô/bụi mịn và trạng thái ô nhiễm hỗn hợp cùng thời điểm. | Thuộc nhóm Ô nhiễm (`62,44%`) |
| **4. Khí tượng tức thời tại giờ đích** | 7 | Nhiệt độ `2m`, độ ẩm tương đối `2m`, điểm sương `2m`, áp suất bề mặt, lượng mưa, tốc độ gió `10m`, chiều cao lớp biên khí quyển (BLH) | Tại thời điểm mục tiêu $t + 24\text{h}$ | `°C`, `%`, `hPa`, `mm`, `m/s`, `m` | Mô tả trực tiếp trạng thái khí quyển tại thời điểm cần dự báo (điều kiện khuếch tán, độ ẩm ngưng kết và nghịch nhiệt). | Thuộc nhóm Khí tượng (`24,73%`) |
| **5. Nhiệt động lực học & Biến thiên 24h** | 7 | Sin/Cos hướng gió, hệ số thông gió (`gió × BLH`), chênh lệch 24h của nhiệt độ, áp suất, BLH và tổng lượng mưa 24h | Giữa mốc gốc $t$ và mốc đích $t + 24\text{h}$ | `[-1, 1]`, `m²/s`, `°C`, `hPa`, `m`, `mm` | Nhận diện các đợt không khí lạnh tràn về (áp suất tăng, nhiệt độ giảm), sự sụp đổ lớp biên và hiệu ứng rửa trôi ướt do mưa. | Thuộc nhóm Khí tượng (`24,73%`) |
| **6. Tích phân quỹ đạo thời tiết 24h** | 6 | BLH trung bình & cực tiểu 24h, gió trung bình 24h, hệ số thông gió trung bình 24h, độ ẩm trung bình 24h, số giờ có mưa trong 24h | Suốt quỹ đạo `[t+1 .. t+24]` | `m`, `m/s`, `m²/s`, `%`, `giờ` | Khắc phục điểm mù của việc chỉ nhìn 1 thời điểm đơn lẻ; đo tổng năng lượng tích tụ hoặc phát tán bụi xuyên suốt cả 24 giờ chuyển tiếp. | Thuộc nhóm Khí tượng (`24,73%`) |
| **7. Chu kỳ thời gian & Không gian** | 6 | Sin/Cos giờ trong ngày, Sin/Cos ngày trong năm, vĩ độ chuẩn hóa, kinh độ chuẩn hóa | Tại thời điểm mục tiêu $t + 24\text{h}$ | `[-1, 1]` | Mã hóa tuần hoàn chu kỳ sinh hoạt ngày–đêm, chu kỳ mùa khô/mưa trong năm và vị trí địa lý Bắc–Trung–Nam. | Nhóm Thời gian & Không gian (`12,83%`) |
| **Biến mục tiêu (Nhãn)** | 1 | Giá trị `PM2.5` tại thời điểm đích (`+24h` ở Pha 2; `+48h .. +168h` ở Pha 2B) | Tại $t + 24d$ ($d = 1 \dots 7$) | Thang AQI thành phần (`0–500`) | Biến mục tiêu dự báo; các mẫu có nhãn đích là nội suy đều bị gắn mặt nạ loại khỏi hàm mất mát huấn luyện. | — |

---

## 4. Bảng phân chia tập dữ liệu và kiểm toán chất lượng

| Tập dữ liệu | Khung thời gian (`target_time`) | Số mẫu | Tỷ trọng | Vai trò trong Pipeline | Kiểm soát chống rò rỉ & Nhiễu nhãn |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **Tập Huấn luyện (Train)** | `15/12/2023 00:00` → `25/12/2025 06:00` | `195.701` | `70,0%` | Học trọng số mạng Global ANN, trọng số `WrappedLoss` (33 nhóm tỉnh × năm) và 7 nhánh Direct Multi-Horizon | Chỉ dùng tập này để khớp bộ khôi phục `Met-Diurnal Imputation` và `StandardScaler`; loại `4.455` mẫu có nhãn đích nội suy khỏi hàm mất mát. |
| **Tập Kiểm định (Validation)** | `25/12/2025 07:00` → `10/04/2026 03:00` | `27.951` | `10,0%` | Chọn vòng lặp dừng sớm tối ưu (Best Epoch `11`), điều chỉnh tốc độ học và chọn trọng số tốt nhất cho các nhánh Ngày 2–7 | Rơi trọn vào mùa đông–xuân có nhiều đợt ô nhiễm cao, giúp chọn mô hình cân bằng tốt cả vùng nền lẫn vùng đỉnh. |
| **Tập Kiểm thử (Test)** | `10/04/2026 04:00` → `07/11/2026 23:00` | `55.924` | `20,0%` | Đánh giá độc lập đúng 1 lần duy nhất cho cả dự báo `+24h` và đa tầm nhìn `+24h .. +168h` | Kéo dài gần 7 tháng qua đủ chuyển giao Xuân–Hè–Thu–Đầu Đông; tách báo cáo riêng cho nhóm mẫu đo thật (`100%` không nội suy). |
| **Tổng cộng** | **`15/12/2023` → `07/11/2026`** | **`279.576`** | **`100,0%`** | **11 tỉnh × 25.416 mốc giờ đồng bộ** | Đã thay thế `4.955` giờ nối thẳng dài `> 6h`; `0` giá trị khuyết thiếu ở đầu vào và đầu ra. |
