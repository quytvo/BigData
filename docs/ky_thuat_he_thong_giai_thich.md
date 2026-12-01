# TỔNG HỢP VÀ GIẢI THÍCH CÁC KỸ THUẬT CHÍNH TRONG DỰ ÁN

> **Mục đích tài liệu:** Hệ thống hóa toàn bộ 30 kỹ thuật cốt lõi được sử dụng xuyên suốt đồ án **Medallion Delta Lakehouse (Delta Lake 3.2.0 + CloudSim Plus 8.5.7)** — từ thu nạp, lưu trữ giao dịch ACID, xử lý phân tán, xử lý luồng hợp nhất, học sâu dự báo đến mô phỏng tối ưu chi phí đám mây — bằng ngôn ngữ học thuật dễ hiểu, hoàn toàn không dùng mã nguồn hay tên biến kỹ thuật thô. Tài liệu phù hợp để ôn tập nhanh trước khi thuyết trình và trả lời phản biện (`01/12/2026`).

---

## TÓM TẮT NHANH 6 NHÓM KỸ THUẬT CỐT LÕI

| Nhóm kỹ thuật | Vai trò trong hệ thống | Kết quả thực chứng tiêu biểu |
| :--- | :--- | :--- |
| **1. Lưu trữ & Kiến trúc Delta Lakehouse** | Tổ chức 3 tầng Medallion trên chuẩn giao dịch ACID Delta Lake 3.2.0 | Nén `9,36×`, giảm `88,7×` dữ liệu quét, truy vấn nhanh `14,7×` ở quy mô `50x` |
| **2. Thu nạp dữ liệu quy mô lớn** | Gom dữ liệu quan trắc và lưới khí tượng ổn định, ít tốn bộ nhớ | Xử lý lưới khí tượng `1,29 GB` với đỉnh bộ nhớ chỉ `249,62 MB` |
| **3. Xử lý phân tán & Kiểm soát chất lượng** | Làm sạch, đồng bộ và kiểm toán dữ liệu không làm chậm hệ thống | `0` giá trị khuyết, `0` nồng độ âm, `0` xáo trộn mạng khi nối bảng chiều |
| **4. Cập nhật ACID & Xử lý luồng thống nhất** | Cập nhật nguyên tử theo tỉnh kèm Time Travel và gộp luồng trực tiếp | Delta `replaceWhere` (`v0 → v1`, khớp `10⁻⁹`); luồng `MERGE` `104,62` dòng/giây, `0` trùng lặp |
| **5. Phân tích dữ liệu & Học sâu dự báo** | Khai phá quy luật vật lý khí quyển và dự báo chính xác vùng đỉnh | Xếp hạng `#1/6` (`RMSE = 14,28 µg/m³`), tỷ lệ bắt đỉnh vượt chuẩn `62,66%` |
| **6. Mô phỏng đám mây & FinOps (CLO5)** | Cân bằng tốc độ và hóa đơn đám mây khi nhân quy mô `10x–50x` | Cụm đàn hồi giảm `63,94%–89,94%` chi phí CPU (`-25,30%` GPU T4), hiệu suất cấp phát lõi `93,47%` |

---

## NHÓM 1: KIẾN TRÚC LƯU TRỮ VÀ TỔ CHỨC DỮ LIỆU LỚN

### 1. Kiến trúc Medallion Delta Lakehouse (Tầng Thô Bất Biến – Tầng Sạch & Tầng Đặc Trưng trên Delta Lake 3.2.0)
- **Bản chất:** Tổ chức kho dữ liệu thành ba tầng tinh chế nối tiếp nhau như dây chuyền lọc nước qua ba bể lắng, kết hợp lớp quản trị giao dịch mở **Delta Lake 3.2.0**. Tầng đầu tiên (Tầng Đồng / Thô) giữ nguyên bản dữ liệu gốc dạng tệp thô bất biến (CSV và lưới NetCDF4) để tra cứu và chạy lại khi cần; tầng thứ hai (Tầng Bạc / Sạch) và tầng thứ ba (Tầng Vàng / Đặc trưng) được lưu trữ dưới dạng bảng **Delta Lake** có nhật ký giao dịch nguyên tử (*Transaction Log*).
- **Giải quyết vấn đề gì:** Tách bạch hoàn toàn dữ liệu thô với dữ liệu phân tích, đảm bảo tính toàn vẹn giao dịch ACID (không bao giờ xuất hiện bảng bị ghi dở dang), kiểm soát chặt cấu trúc bảng, hỗ trợ nhiều luồng đọc/ghi đồng thời và cho phép **quay ngược thời gian (*Time Travel*)** về bất kỳ phiên bản dữ liệu nào trước đó.

### 2. Lưu trữ hướng cột nén Snappy kết hợp Nhật ký giao dịch Delta Lake
- **Bản chất:** Bên dưới lớp nhật ký giao dịch Delta Lake là các tệp dữ liệu hướng cột nén bằng thuật toán tốc độ cao Snappy. Thay vì ghi từng dòng nối tiếp nhau như bảng văn bản thuần (CSV), lưu trữ hướng cột gom các giá trị của cùng một thuộc tính nằm liền kề nhau để nén chặt và giải nén cực nhanh, trong khi nhật ký giao dịch ghi nhận chính xác danh sách tệp hợp lệ của từng phiên bản bảng.
- **Giải quyết vấn đề gì:** Cắt giảm mạnh dung lượng lưu trữ dài hạn, loại bỏ nguy cơ đọc nhầm tệp cũ còn sót lại sau cập nhật (*stale files*) và tăng tốc độ đọc chọn lọc.
- **Hiệu quả thực chứng:** Ở quy mô nhân bản độc lập `50x` (`12,04 triệu` bản ghi), dung lượng đĩa giảm **`9,36×`** (từ `4,38 GB` văn bản thuần xuống còn **`468,09 MB`** Delta Lake) và tốc độ ghi ETL nhanh hơn **`2,71×`** (`9,62` giây so với `26,02` giây).

### 3. Cắt tỉa phân vùng theo không gian (*Partition Pruning*)
- **Bản chất:** Chia kho bảng Delta Lake thành các thư mục con riêng biệt theo từng tỉnh/thành phố (tương tự việc chia hồ sơ vào 11 ngăn tủ dán nhãn sẵn tên tỉnh). Khi người dùng yêu cầu dữ liệu riêng của Hà Nội, bộ máy truy vấn tra cứu nhật ký giao dịch và chỉ mở đúng ngăn tủ của Hà Nội, bỏ qua hoàn toàn 10 ngăn còn lại.
- **Giải quyết vấn đề gì:** Loại bỏ hiện tượng quét toàn bộ kho dữ liệu khi phân tích hoặc cập nhật cục bộ cho một địa phương.
- **Hiệu quả thực chứng:** Khi kết hợp nén cột (`9,36×`) với cắt tỉa phân vùng (`~11×`), lượng dữ liệu quét đĩa cho một tỉnh giảm tới **`88,7×`** (`49,40 MB` so với `4.383,31 MB`) và tốc độ truy vấn Hà Nội nhanh hơn **`14,7×`** (`1,48` giây so với `21,76` giây) ở quy mô `50x`.

### 4. Đọc ảnh chụp nhất quán (*Snapshot Read*) và Đẩy phép chọn cột xuống tầng lưu trữ (*Projection Pushdown*)
- **Bản chất:** Trình đọc dữ liệu đọc đúng ảnh chụp phiên bản mới nhất qua nhật ký giao dịch Delta Lake (không quét nhầm tệp lịch sử), đồng thời chỉ giải nén đúng danh sách các cột thực sự cần dùng ngay tại lớp đĩa, không nạp các cột thừa vào bộ nhớ chính.
- **Giải quyết vấn đề gì:** Kho đặc trưng tầng Vàng lưu tới `70` cột phục vụ đa mục đích (mạng nơ-ron, mô hình cây quyết định và bảng biểu thống kê), nhưng mạng nơ-ron không cần toàn bộ số cột đó.
- **Hiệu quả thực chứng:** Bước huấn luyện chỉ đọc đúng `50` trên `70` cột hợp lệ vào bộ nhớ, tiết kiệm ngay `28,6%` lưu lượng nạp cột.

### 5. Bỏ qua khối dữ liệu nhờ sắp xếp tăng dần (*Min/Max Data Skipping*)
- **Bản chất:** Mỗi tệp dữ liệu trong bảng Delta Lake được chia thành các khối nhỏ kèm thống kê giá trị nhỏ nhất và lớn nhất của từng cột được ghi sẵn cả trong tệp lẫn nhật ký giao dịch. Khi dữ liệu trong mỗi phân vùng tỉnh được sắp xếp tăng dần tuyệt đối theo trục thời gian trước khi ghi, hệ thống chỉ cần kiểm tra nhãn nhỏ nhất/lớn nhất để nhảy qua toàn bộ các khối nằm ngoài khung ngày giờ cần tìm.
- **Giải quyết vấn đề gì:** Tăng tốc độ đọc khi chỉ cần trích xuất một đoạn thời gian ngắn (ví dụ 3 ngày gần nhất cho cập nhật gia tăng).

### 6. Chống phân mảnh tệp nhỏ và Sổ đăng ký siêu dữ liệu đặc trưng (*Feature Registry*)
- **Bản chất:** Trước khi ghi đĩa, dữ liệu được gom gọn sao cho mỗi tỉnh tương ứng đúng một tệp hoạt động duy nhất trong phiên bản hiện hành (tránh sinh hàng trăm tệp li ti gây nghẽn thao tác liệt kê tệp trên lưu trữ đám mây). Đồng thời, hệ thống xuất kèm một bản danh mục siêu dữ liệu mô tả phiên bản Delta, ý nghĩa, đơn vị và nguồn gốc của toàn bộ `58` đặc trưng.
- **Hiệu quả thực chứng:** Cả ba bảng tầng Bạc và bảng tầng Vàng đều đạt chuẩn `11` phân vùng / `11` tệp hoạt động, giữ tổng chi phí thao tác truy cập kho lưu trữ đám mây (bao gồm cả nhật ký giao dịch Delta) ở mức không đáng kể (`$0,000010` mỗi lần chạy).

---

## NHÓM 2: THU NẠP DỮ LIỆU QUY MÔ LỚN VÀ XỬ LÝ BẤT ĐỒNG BỘ

### 7. Thu nạp bất đồng bộ giới hạn luồng và Lùi thời gian theo hàm mũ (*Exponential Backoff*)
- **Bản chất:** Thay vì gửi từng yêu cầu mạng rồi đứng chờ xong mới gửi tiếp (tuần tự), hệ thống gửi nhiều yêu cầu song song nhưng giới hạn số kết nối đồng thời tối đa để không làm quá tải máy chủ nguồn. Nếu gặp lỗi mạng hoặc máy chủ báo bận, hệ thống tự động chờ theo chu kỳ tăng dần (ví dụ 1 giây, 2 giây, 4 giây) trước khi thử lại.
- **Giải quyết vấn đề gì:** Rút ngắn đáng kể thời gian thu thập hàng trăm nghìn bản ghi theo giờ trong 2,5 năm mà vẫn tránh bị máy chủ chặn kết nối.

### 8. Dấu mốc tiến độ theo trạm (*Per-Station Watermark*) và Ghi đổi tên nguyên tử (*Atomic Rename*)
- **Bản chất:** Mỗi trạm quan trắc tự lưu lại thời điểm cuối cùng đã tải thành công để lần chạy sau chỉ tải phần dữ liệu mới phát sinh. Khi lưu tệp thô tầng Đồng, dữ liệu được ghi vào một tệp tạm trước rồi mới đổi tên thay thế tệp chính trong một thao tác duy nhất.
- **Giải quyết vấn đề gì:** Đảm bảo không tải lặp dữ liệu cũ và tuyệt đối không để lại tệp bị ghi dở dang nếu mất điện hoặc đứt mạng giữa chừng.

### 9. Đọc dòng dữ liệu đa chiều theo lát cắt không gian (*Streaming Slicing*)
- **Bản chất:** Dữ liệu tái phân tích khí tượng toàn cầu có cấu trúc lưới không gian ba chiều (vĩ độ × kinh độ × thời gian) rất nặng (`1,29 GB`). Thay vì nạp trọn cả khối lưới khổng lồ vào bộ nhớ rồi mới lọc ra 11 tỉnh, hệ thống mở kết nối đọc trực tiếp các lát cắt đúng tại 11 tọa độ tỉnh rồi giải phóng bộ nhớ ngay.
- **Giải quyết vấn đề gì:** Xóa bỏ hoàn toàn nguy cơ tràn bộ nhớ (Out-of-Memory) trên máy tính cấu hình trung bình.
- **Hiệu quả thực chứng:** Mức tiêu thụ bộ nhớ đỉnh khi trích xuất toàn bộ kho lưới khí tượng `1,29 GB` chỉ dừng ở `249,62 MB`.

---

## NHÓM 3: XỬ LÝ PHÂN TÁN, TỐI ƯU TRUY VẤN VÀ KIỂM SOÁT CHẤT LƯỢNG

### 10. Thực thi thuần biểu thức tối ưu hóa nội bộ — Không dùng hàm ngoài máy ảo
- **Bản chất:** Bộ máy xử lý phân tán Apache Spark vận hành trên máy ảo Java (JVM) với trình biên dịch tối ưu hóa kế hoạch thực thi nội bộ (*Catalyst Optimizer* và *Tungsten*). Nếu chèn các hàm tự viết bằng Python bên ngoài, dữ liệu buộc phải đóng gói và gửi qua lại giữa hai tiến trình cho từng dòng một, gây chậm gấp `10×–50×`. Do đó, toàn bộ khâu lọc ngoại lai, tính cửa sổ trượt, nội suy và tạo `58` đặc trưng đều được diễn đạt bằng các phép toán chuẩn gốc của Spark.
- **Giải quyết vấn đề gì:** Giữ toàn bộ tính toán diễn ra trực tiếp trong bộ nhớ tối ưu của máy ảo, bảo đảm tốc độ cao khi mở rộng quy mô lên hàng chục triệu dòng.

### 11. Tối ưu truy vấn thích ứng lúc chạy (*Adaptive Query Execution*)
- **Bản chất:** Trong quá trình chạy thực tế, bộ máy phân tán tự theo dõi kích thước dữ liệu thật sinh ra sau mỗi bước trung gian để tự động gộp các phân vùng quá nhỏ (tránh lãng phí chi phí điều phối tác vụ nhỏ lẻ) và chia nhỏ các phân vùng bị phình to bất thường khi nối bảng (xử lý lệch tải dữ liệu).
- **Giải quyết vấn đề gì:** Ngăn tình trạng một nút xử lý bị quá tải trong khi các nút khác đã xong việc và phải ngồi chờ.

### 12. Nối bảng phát tán (*Broadcast Hash Join*)
- **Bản chất:** Khi nối một bảng quan trắc rất lớn (hàng trăm nghìn đến hàng triệu dòng) với một bảng danh mục rất nhỏ (`17` trạm ánh xạ về `11` tỉnh, dung lượng dưới `2 KB`), thay vì xáo trộn toàn bộ bảng lớn qua mạng theo khóa nối, hệ thống sao chép bản nhỏ gửi phát tán tới tất cả các nút xử lý để ghép trực tiếp tại chỗ.
- **Hiệu quả thực chứng:** Quan sát trên giao diện giám sát Spark Web UI xác nhận `0` lưu lượng xáo trộn mạng ở bước gộp trạm cấp tỉnh và `0` hiện tượng tràn bộ nhớ tạm ra đĩa.

### 13. Tuần tự hóa gọn nhẹ (*Kryo*) và Chuyển đổi dữ liệu dạng cột không sao chép (*Arrow*)
- **Bản chất:** Sử dụng cơ chế mã hóa nhị phân gọn nhẹ (*Kryo*) để thu nhỏ kích thước gói tin khi truyền giữa các nút xử lý, kết hợp chuẩn bộ nhớ dạng cột (*Apache Arrow*) giúp trao đổi dữ liệu giữa Spark/Delta Lake và thư viện học máy mà không phải chuyển đổi định dạng từng dòng tốn kém.
- **Giải quyết vấn đề gì:** Giảm áp lực bộ nhớ chính và rút ngắn thời gian chuyển giao dữ liệu giữa tầng lưu trữ và tầng học máy.

### 14. Kiểm toán chất lượng nội tuyến (*In-flight Observation*) và Chốt chặn dừng sớm (*Fail-Fast*)
- **Bản chất:** Thay vì ghi xong dữ liệu xuống đĩa rồi mới mở lại toàn bộ bảng để đếm lỗi (tốn gấp đôi thời gian đọc/ghi), hệ thống gắn các bộ đếm thống kê đi kèm ngay trên luồng dữ liệu đang chảy xuống đĩa. Ngay khi kết thúc lượt ghi, các điều kiện kiểm định bắt buộc được đối chiếu; nếu xuất hiện dù chỉ một ô khóa khuyết, một giá trị rỗng ngoài biên hoặc một giá trị nồng độ bụi âm, hệ thống lập tức dừng toàn bộ dây chuyền để ngăn dữ liệu hỏng lan sang tầng sau.
- **Hiệu quả thực chứng:** Bảo chứng `0` giá trị khuyết và `0` giá trị âm trên toàn bộ `240.768` bản ghi tầng sạch và `240.240` bản ghi tầng đặc trưng.

### 15. Lọc ngoại lai 3 mức, Xóa ngược trung vị giả và Nội suy minh bạch hai chế độ
- **Bản chất:** Dữ liệu cảm biến thô được phân loại 3 mức (hợp lệ, vượt ngưỡng cảnh báo cao và bất khả thi vật lý để loại bỏ). Tại các tỉnh có nhiều trạm đo, nếu một trạm mất tín hiệu lâu và được điền tạm bằng giá trị trung vị tĩnh trước khi gộp tỉnh, giá trị tĩnh đó sẽ kéo lệch số liệu thật của các trạm còn hoạt động; vì vậy hệ thống chủ động xóa ngược toàn bộ `6.471` ô trung vị tạm này trước khi tính trung bình tỉnh. Đối với các đoạn trống còn lại ở cấp tỉnh, hệ thống cung cấp hai chế độ minh bạch: nội suy hai chiều cho đoạn ngắn và chế độ nhân quả chỉ dùng dữ liệu quá khứ cho môi trường vận hành nghiêm ngặt.
- **Hiệu quả thực chứng:** Kiểm toán độc lập chứng minh tỷ lệ bản ghi nội suy chỉ chiếm `1,86%` toàn tầng sạch và `2,10%–2,15%` trên tập kiểm thử.

### 16. Đối chiếu tương đương số học (*Data Diff*) và Kiểm thử tự động trong Docker
- **Bản chất:** Khi chuyển hóa logic xử lý dữ liệu sang nền tảng phân tán Delta Lake, kết quả đầu ra được so khớp trực tiếp từng ô với một phiên bản tính toán tham chiếu độc lập trên toàn bộ `59` cột trong ngưỡng `< 10⁻⁵` (sai số cực đại thực đo chỉ **`2,29 × 10⁻⁷`**, riêng cập nhật gia tăng khớp xây dựng toàn phần tới `10⁻⁹`).
- **Hiệu quả thực chứng:** Toàn bộ **`47/47` ca kiểm thử tự động** phủ suốt `8` bộ kiểm thử kiến trúc cốt lõi (gồm cả Delta ACID, Time Travel và gộp luồng) đạt `100% PASS` trong `105,81` giây ngay bên trong container Docker chuẩn.

---

## NHÓM 4: CẬP NHẬT GIA TĂNG ACID VÀ XỬ LÝ LUỒNG THỐNG NHẤT

### 17. Cập nhật gia tăng nguyên tử theo phân vùng (*Delta ACID `replaceWhere`*) và Du hành thời gian (*Time Travel*)
- **Bản chất:** Khi chỉ có một tỉnh phát sinh dữ liệu mới trong một khoảng thời gian ngắn, thay vì tính lại toàn bộ `240.240` dòng của cả 11 tỉnh trong 2,5 năm, hệ thống xác định chính xác vùng thời gian bị ảnh hưởng (bao gồm `24` giờ trước đó do nhãn dự báo và `48` giờ sau đó do biến trễ lớn nhất), chỉ tính lại đúng phần cục bộ đó rồi ghi đè nguyên tử duy nhất phân vùng của tỉnh bị thay đổi thông qua cơ chế giao dịch của Delta Lake. Mọi phiên bản trước khi cập nhật vẫn được lưu giữ nguyên vẹn trong nhật ký giao dịch để có thể truy vấn ngược (*Time Travel*) phục vụ kiểm toán hoặc phục hồi sự cố.
- **Giải quyết vấn đề gì:** Thay thế hoàn toàn thao tác hoán đổi thư mục thủ công ở mức hệ điều hành, đảm bảo tính nhất quán đa người đọc/ghi, tránh hỏng dữ liệu giữa chừng và tiết kiệm hơn `90%` lưu lượng ghi đĩa.
- **Hiệu quả thực chứng:** Khớp tuyệt đối với xây dựng toàn phần tới ngưỡng `10⁻⁹`, nâng phiên bản bảng từ `v0 → v1` nguyên tử và truy vấn đối soát lại phiên bản `v0` thành công `100%`.

### 18. Xử lý luồng theo thời gian sự kiện với Ngưỡng chờ dữ liệu trễ (*Event-Time Watermarking*)
- **Bản chất:** Dữ liệu từ trạm quan trắc thực tế thường về chậm so với thời điểm đo thực tế do nghẽn mạng. Cơ chế xử lý theo thời gian sự kiện sắp xếp bản ghi theo đúng giờ đo chứ không theo giờ máy chủ nhận được. Ngưỡng chờ `6` giờ cho phép hệ thống mở cửa sổ đợi thêm tối đa `6` giờ để đón và khử trùng lặp các bản ghi đến trễ hợp lệ, đồng thời loại bỏ dứt khoát các bản ghi quá hạn để tránh bộ nhớ phình to vô hạn.
- **Hiệu quả thực chứng:** Thực nghiệm xác nhận hệ thống gộp chính xác các bản ghi trễ dưới `6` giờ và thả đúng bản ghi vượt quá ngưỡng `6` giờ.

### 19. Luồng thống nhất (*Unified Streaming + Delta `MERGE`*), Điểm kiểm tra bền vững và Kích hoạt theo lịch
- **Bản chất:** Gom các bản ghi trong từng khung `1` giờ cố định không chồng lấn; lưu toàn bộ tiến độ đọc và trạng thái cửa sổ xuống đĩa sau mỗi lô xử lý để khi khởi động lại sau sự cố sẽ tiếp tục chính xác từ điểm dừng; đồng thời dùng thao tác **gộp nguyên tử (`MERGE`)** theo khóa `(tỉnh, thời điểm)` để cập nhật hoặc chèn thẳng dữ liệu luồng vào chính bảng tầng Bạc Delta Lake (hợp nhất hoàn toàn hai nhánh xử lý lô và xử lý luồng trên cùng một kho bảng). Thay vì bật máy chủ nghe luồng liên tục 24/7 gây tốn tiền, hệ thống dùng chế độ kích hoạt định kỳ: thức dậy, xử lý trọn toàn bộ các tệp mới xuất hiện rồi tắt máy ngay.
- **Hiệu quả thực chứng:** Đạt thông lượng `104,62` dòng/giây, `0` bản ghi trùng lặp sau khi mô phỏng sập và khởi động lại (cả khi gộp lặp lại vào tầng Bạc Delta), giúp tiết kiệm khoảng `93%` chi phí thời gian chạy máy ảo so với máy ảo trực 24/7 (`~$1,77` so với `~$26,50/tháng`).

---

## NHÓM 5: PHÂN TÍCH DỮ LIỆU, KỸ THUẬT ĐẶC TRƯNG VÀ HỌC SÂU DỰ BÁO

### 20. Tương quan phi tuyến (*Spearman*), Kiểm định đa cộng tuyến (*VIF*) và Tự tương quan (*ACF*)
- **Bản chất:**
  - *Tương quan hạng Spearman* đo mức độ đồng biến hoặc nghịch biến đơn điệu giữa các yếu tố khí tượng và bụi mịn ngay cả khi mối quan hệ không phải đường thẳng.
  - *Hệ số phóng đại phương sai (VIF)* phát hiện các biến đầu vào bị trùng lặp thông tin tuyến tính với nhau (chẳng hạn độ hụt điểm sương là hiệu trực tiếp của nhiệt độ và điểm sương, đồng thời tương quan `-0,99` với độ ẩm tương đối nên gây dư thừa tuyệt đối).
  - *Hàm tự tương quan (ACF)* đo mức độ phụ thuộc của nồng độ bụi hiện tại với chính nó ở quá khứ sau 1 giờ, 24 giờ, 48 giờ đến 168 giờ.
- **Giải quyết vấn đề gì:** Cung cấp căn cứ khoa học trực tiếp để lọc giữ đúng `39` đặc trưng sạch, loại bỏ biến đa cộng tuyến và chọn độ dài chuỗi trễ `48` giờ (nắm bắt hai đỉnh lặp chu kỳ ngày đêm tại `24` giờ và `48` giờ).

### 21. Đặc trưng vật lý khí quyển và Mã hóa chu kỳ lượng giác
- **Bản chất:** Thay vì chỉ đưa dữ liệu thô, hệ thống tạo các đại lượng mang ý nghĩa vật lý trực tiếp như hệ số thông gió (tích tốc độ gió và độ cao tầng biên khí quyển), tổng lượng mưa và số giờ mưa trong 24 giờ để phản ánh rửa trôi ướt (giảm trung bình `42,9%` nồng độ bụi), và độ biến thiên 24 giờ của nhiệt độ, áp suất để nhận diện sóng không khí lạnh. Các đại lượng có tính vòng tròn như giờ trong ngày, ngày trong năm và hướng gió được chuyển sang cặp hàm sin–cosin để điểm `23h` liền kề tự nhiên với `0h` và `359°` liền kề với `0°`.
- **Hiệu quả thực chứng:** Nhóm đặc trưng khí tượng và nhiệt động lực học đóng góp `21,37%` trọng số quyết định dự báo của mô hình, đặc biệt hiệu quả tại miền Bắc vào mùa đông.

### 22. Không gian nhúng định danh địa phương (*Station Embedding*) trong Mô hình toàn cục
- **Bản chất:** Thay vì huấn luyện 11 mô hình riêng lẻ (mỗi mô hình có ít dữ liệu và khó học chung quy luật vật lý khí quyển), hệ thống dùng một mạng nơ-ron chung cho cả 11 tỉnh và cấp cho mỗi tỉnh một vectơ đại diện đặc trưng `8` chiều có thể tự học trong quá trình huấn luyện. Vectơ này đóng vai trò như "chữ ký riêng" ghi nhận nền phát thải và địa hình đặc thù của từng tỉnh.
- **Giải quyết vấn đề gì:** Vừa tận dụng toàn bộ `239.976` mẫu dữ liệu chung để học quy luật khí tượng, vừa phân biệt chính xác đặc trưng vùng miền từ Hà Nội đến TP. Hồ Chí Minh.

### 23. Mạng nơ-ron kết nối phần dư (*Residual MLP*) và Dự báo trực tiếp đa tầm nhìn (*Direct Multi-Horizon*)
- **Bản chất:** Thay vì bắt mạng nơ-ron đoán thẳng nồng độ tuyệt đối từ con số không, kết nối phần dư cộng thẳng nồng độ hiện tại vào đầu ra, giúp mạng chỉ cần tập trung học *mức tăng hoặc giảm* trong tương lai. Đồng thời, thay vì dự báo cuốn chiếu từng ngày rồi lấy kết quả sai của ngày hôm trước làm đầu vào cho ngày hôm sau (dễ khuếch đại sai số), mạng xuất trực tiếp cùng lúc cả `7` đầu dự báo từ Ngày 1 đến Ngày 7.
- **Hiệu quả thực chứng:** Xếp hạng `#1/6` mô hình (`RMSE = 14,28 µg/m³`, cải thiện `+18,76%` ở Ngày 1 và mở rộng ưu thế lên `+32,69%` ở Ngày 5).

### 24. Hàm mất mát bất đối xứng nhấn trọng số đỉnh (*Peak-Weighted Asymmetric Huber Loss*)
- **Bản chất:** Hàm sai số bình phương thông thường khiến mô hình có xu hướng đoán an toàn quanh mức trung bình và hay đoán thấp các đợt ô nhiễm nặng. Hàm mất mát thiết kế riêng kết hợp tính ổn định trước nhiễu (Huber) với cơ chế phạt bất đối xứng nặng hơn mỗi khi mô hình dự báo *thấp hơn thực tế* tại vùng vượt quy chuẩn quốc gia (`50 µg/m³`).
- **Hiệu quả thực chứng:** Nâng tỷ lệ bắt trúng các giờ ô nhiễm đỉnh vượt chuẩn lên `62,66%`, vượt trội rõ rệt so với rừng ngẫu nhiên (`55,40%`) và cây tăng cường độ dốc LightGBM (`54,47%`).

### 25. Kiểm soát rò rỉ dữ liệu 4 lớp và Phân tách giả định *Perfect Prognosis*
- **Bản chất:** Ngăn tuyệt đối việc thông tin tương lai lọt vào quá trình học qua 4 lớp bảo vệ: (1) chia tập huấn luyện – kiểm định – kiểm thử thuần theo trục thời gian không xáo trộn; (2) chỉ ước lượng tham số chuẩn hóa và điền khuyết trên tập huấn luyện; (3) che mặt nạ loại bỏ `3.302` mẫu có nhãn nội suy khỏi tính đạo hàm để mô hình chỉ học từ số đo thật; và (4) cân bằng trọng số giữa `22` cặp tỉnh–năm để vùng ô nhiễm cao không lấn át toàn bộ mô hình. Đồng thời, nghiên cứu minh bạch tách biệt kịch bản *khí tượng tái phân tích đã biết trước* (*Perfect Prognosis*, dùng để chấm công bằng giữa 6 thuật toán) với kịch bản *vận hành thực tế* (*Operational Forecast*, dùng dự báo thời tiết số trị có sai số riêng).

---

## NHÓM 6: MÔ PHỎNG HẠ TẦNG ĐÁM MÂY VÀ QUẢN TRỊ CHI PHÍ (CLO5 & FINOPS)

### 26. Cô lập tài nguyên Container và Hiệu chỉnh tải theo thời gian chạy thực đo (*Wall-Time*)
- **Bản chất:** Đóng gói toàn bộ môi trường xử lý Delta Lake và học máy vào container giới hạn cứng `4` lõi CPU và `8 GB` bộ nhớ để mô phỏng trung thực một máy ảo đám mây tiêu chuẩn. Khi đưa số liệu sang bộ mô phỏng đám mây, khối lượng tác vụ được hiệu chỉnh trực tiếp từ *thời gian bấm đồng hồ chạy thực tế trên đúng 4 lõi* (`39,58` giây cho 11 tác vụ ETL song song và `343,40` giây cho pha huấn luyện) thay vì lấy tổng thời gian CPU chia đều cho 4 (tránh giả định phi thực tế rằng mọi tác vụ đều tận dụng hoàn hảo 100% cả 4 lõi).
- **Giải quyết vấn đề gì:** Loại bỏ sai số lạc quan quá mức thường gặp trong các mô phỏng lý thuyết thuần túy.

### 27. Mô phỏng sự kiện rời rạc (CloudSim Plus 8.5.7) và Thí nghiệm kiểm soát biến
- **Bản chất:** Mô phỏng chi tiết từng sự kiện bật máy ảo, truyền dữ liệu, thực thi tác vụ xử lý song song theo từng tỉnh, đồng bộ trước pha huấn luyện và tắt máy ảo theo biểu giá công khai theo từng giây của Google Cloud (vùng Singapore), bao gồm cả đĩa khởi động và thao tác nhật ký giao dịch Delta Lake. Để so sánh công bằng các kiến trúc cụm (`1`, `3`, `11` và `3 → 1` máy ảo), loại máy ảo và định dạng lưu trữ Delta Lake được giữ đồng nhất hoàn toàn giữa tất cả các kịch bản.
- **Giải quyết vấn đề gì:** Đánh giá định lượng được chi phí và thời gian ở quy mô `10x` và `50x` (`12,04 triệu` dòng) một cách lặp lại chính xác mà không tốn chi phí thuê cụm lớn thật trong phạm vi môn học.

### 28. Định luật Amdahl và Hiệu suất cấp phát tài nguyên toàn cụm
- **Bản chất:** *Định luật Amdahl* chỉ ra rằng tốc độ tăng tối đa khi thêm máy tính bị chặn cứng bởi phần công việc không thể chia song song. Trong hệ thống Delta Lake này, pha huấn luyện tập trung chiếm tới **`89,7%`** thời gian thực thi (`343,40 / 382,98` giây), nên dù mở rộng lên `11` máy ảo thì tổng thời gian cũng chỉ nhanh hơn tối đa **`1,104×`** (và `1,074×` với `3` máy). *Hiệu suất cấp phát lõi xử lý* đo tỷ lệ giữa công việc thực sự được thực hiện với tổng dung lượng lõi–giây phải trả tiền trên toàn cụm (bao gồm cả thời gian khởi động và thời gian máy ngồi rỗi).
- **Hiệu quả thực chứng:** Phơi bày sự lãng phí của cụm tĩnh `11` máy ảo ở `50x` — đắt gấp **`10,03×`** một máy (`$7,88` so với `$0,79`) nhưng hiệu suất cấp phát lõi chỉ còn **`9,41%`** vì `10` máy ảo ngồi chờ suốt gần 5 giờ.

### 29. Kiến trúc cụm đàn hồi (*Elastic Scaling*) và Phân tích điểm tối ưu Pareto theo quy mô
- **Bản chất:** Thay vì giữ nguyên tất cả máy ảo từ đầu đến cuối, kiến trúc đàn hồi chỉ mở rộng lên `3` máy ảo trong pha xử lý song song theo tỉnh rồi lập tức giải phóng `2` máy phụ ngay trước khi bước vào pha huấn luyện đơn nút. Phân tích điểm tối ưu Pareto chỉ rõ ranh giới lựa chọn: ở quy mô nhỏ `1x`, một máy ảo đơn rẻ hơn `18,0%` do hai máy phụ chạy ngắn nhưng bị tính sàn tối thiểu `60` giây mỗi máy của nhà cung cấp đám mây; từ `10x` đến `50x`, cụm đàn hồi trở nên vượt trội rõ rệt.
- **Hiệu quả thực chứng:** Ở quy mô `50x`, cụm đàn hồi giữ hiệu suất cấp phát lõi **`93,47%`**, xuất bảng đặc trưng Gold Delta sớm hơn **`2,68×`** (`34,0` phút xuống `12,7` phút), tăng gấp `3×` tổng bộ nhớ pha ETL (`48 GB`) chống tràn bộ nhớ, giảm **`63,94%`** chi phí so với cụm tĩnh `3` máy (`$2,20`) và **`89,94%`** so với cụm `11` máy (`$7,88`), với phụ phí chỉ **`+0,96%`** (`+$0,0076`) so với `1` máy (`$0,7930` vs `$0,7855`).

### 30. Phân tích độ nhạy (*Sensitivity Analysis*), Lưu trữ đa tầng và Quản trị tài chính đám mây (*FinOps*)
- **Bản chất:**
  - *Phân tích độ nhạy* kiểm tra độ bền vững của kết luận tối ưu khi thay đổi các giả định hạ tầng (thời gian khởi động `0 / 30 / 60` giây, cước truyền mạng khác phân vùng vật lý và tăng tốc pha huấn luyện `5×–10×` bằng bộ xử lý đồ họa GPU).
  - *Lưu trữ đa tầng theo vòng đời* tự động phân loại dữ liệu theo tần suất sử dụng: tầng sạch và đặc trưng Delta đặt ở kho nóng truy cập nhanh, còn dữ liệu thô chuyển dần sang kho lưu trữ lạnh giá rẻ gấp `4×` sau tháng đầu tiên.
  - *Quản trị tài chính đám mây (FinOps)* áp dụng đồng bộ các công cụ kiểm soát hóa đơn: dùng máy ảo giá rẻ có thể thu hồi (*Spot*) cho các nút xử lý song song bất biến (được bảo vệ bởi giao dịch nguyên tử Delta Lake), gói cam kết dài hạn cho tải ổn định, gắn nhãn phân bổ chi phí theo tầng và thiết lập ngưỡng cảnh báo ngân sách tự động (`50% / 80% / 100%`).
- **Hiệu quả thực chứng:** Khi tăng tốc pha huấn luyện `10×` bằng bộ xử lý đồ họa GPU có tính đúng đơn giá đám mây (`$0,6540/giờ` cho nút huấn luyện GPU kết hợp 2 nút phụ CPU rẻ `$0,1472/giờ`), cụm đàn hồi vừa bứt tốc tổng thể lên **`1,517×`** (`62,6` phút xuống `41,3` phút) vừa **rẻ hơn `25,30%`** so với chạy 1 máy GPU đơn (**`$0,5099`** so với **`$0,6825`**, tiết kiệm `$0,1727/lần`) nhờ không để GPU đắt tiền nằm chờ pha Spark Delta ETL; tổng chi phí lưu trữ trọn `14` tháng ở quy mô `50x` chỉ tốn **`$3,98`**.
