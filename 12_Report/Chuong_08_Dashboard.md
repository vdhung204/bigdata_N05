> **Cập nhật trạng thái 16/12/2026:** Các số liệu và ảnh kiểm thử bên dưới là từ gói mẫu PM2.5 năm 2020 và các ca PM10/Daily AQI bổ sung ngày 13/12. TV4 đã bàn giao một export mới gồm sáu view cốt lõi cho 18 partition 2023–2025 vào ngày 15/12. Dashboard chưa được nghiệm thu lại trên export mới này. Không dùng ảnh/số liệu mẫu để tuyên bố Dashboard đã chạy trên toàn bộ 18 partition.
>
# Chương 8 Thiết kế, xây dựng và hướng dẫn Dashboard

*Kết quả kiểm thử Dashboard ngày 13/12/2026 với bộ Parquet thật của TV4.*

## 8.1 Nguồn dữ liệu

Dashboard dùng Streamlit, Plotly và PyDeck. Ứng dụng đọc các bảng tổng hợp từ Hive dưới dạng CSV hoặc Parquet. Toàn bộ file của một phiên xem thuộc cùng thư mục export. Mã bang, hạt, trạm, thông số và POC được xuất dạng chuỗi. Bộ lọc áp dụng trên các trường có trong export tương ứng. [Hợp đồng dữ liệu](../00_Docs/DATA_CONTRACT.md) · [Cấu trúc export và hướng dẫn sử dụng](../09_Dashboard/README.md)

## 8.2 Các trang

| Trang | Nội dung và thao tác |
|---|---|
| Tổng quan | Quy mô dữ liệu, khoảng thời gian, chất lượng và xu hướng tháng khi có dữ liệu tương ứng. |
| Bản đồ trạm | Điểm trạm theo tọa độ, xem mã hoặc tên trạm và lọc bang/hạt. |
| Xu hướng | Chọn kỳ giờ/ngày/tháng/năm theo dữ liệu đã xuất. Chọn thông số, đơn vị, múi giờ và thống kê. Xem số mẫu trong biểu đồ và tải CSV theo bộ lọc. |
| AQI và sự kiện | Tra cứu chỉ số hạt/ngày và các đợt cần chú ý. Sự kiện có ngày bắt đầu, ngày kết thúc, số ngày và AQI lớn nhất. Tải CSV theo bộ lọc. |
| Chất lượng dữ liệu | Xem phạm vi kiểm định và thống kê missing, qualifier, reject và bản ghi nghi trùng do pipeline bàn giao. |
| Trạng thái pipeline | Chọn lượt chạy từ snapshot đã xuất, kiểm tra trạng thái task và trích đoạn log nếu được cung cấp. |

## 8.3 Các quy tắc đọc kết quả

Export hourly mẫu bao phủ PM2.5 năm 2020 và dùng tháng địa phương của trạm. Biểu đồ tách mã thông số, đơn vị đo và múi giờ. Khi người dùng chọn nhiều hạt, trung bình tháng được tính theo số mẫu của từng hạt. Bảng và CSV giữ kết quả gốc ở cấp hạt/tháng. Bản đồ dùng danh mục JDBC. Trang AQI dùng các đợt theo hạt từ dữ liệu ngày giai đoạn 2020–2025. `peak_defining_site` là trạm xác định AQI tại ngày đạt đỉnh của đợt.

## 8.4 Kiểm thử và demo

Đã kiểm tra cả sáu trang với gói Parquet TV4. Tổng quan có 673 trạm có dữ liệu hourly và 7.528.605 dòng hợp lệ. Bản đồ nạp đủ 20.987 vị trí từ chín phần Parquet. Số mẫu cộng từ 5.484 dòng xu hướng khớp 7.528.605. CSV tải từ trình duyệt có 5.484 dòng xu hướng và 14.326 đợt AQI khi giữ bộ lọc mặc định. Báo cáo chất lượng có 0 reject. Trang pipeline hiện sự kiện Pig `SUCCESS` từ lượt bàn giao của TV3. [Ảnh và kết quả kiểm thử](../10_Evidence/TV5/README.md) · [Số dòng export của TV4](../10_Evidence/TV4/tv3_sample_20261213T081241Z/export_counts.tsv)

Hai export mới bổ sung xu hướng giờ/ngày/năm và AQI theo ngày. Đã chạy riêng phần xuất dữ liệu trên Hive 4.0.1 Docker với Hourly PM2.5 và PM10 tại Alabama năm 2020, cùng Daily AQI 2020–2025. Trang pipeline có khu vực đọc trạng thái DAG và task instance từ REST API của Airflow khi được cấu hình. Khu vực log Hive vẫn hiển thị dữ liệu do TV4 xuất. [Minh chứng kiểm thử bổ sung](../10_Evidence/TV5/README.md#kiểm-tra-các-tính-năng-bổ-sung-ngày-13122026)

Phần trình bày có hai slide. Slide đầu trình bày chuỗi task và minh chứng run/retry. Slide thứ hai minh họa khi nào dùng từng trang Dashboard và số liệu được lấy từ đâu. Trong demo, mở lượt chạy mẫu trong Airflow, xem log bước export, mở đúng thư mục kết quả trên Dashboard, lọc một thông số ở trang Xu hướng rồi tải CSV. Tiếp theo chọn một hạt ở trang AQI và kiểm tra phạm vi ở trang Chất lượng dữ liệu.


## 8.5 Phạm vi export hiện hành ngày 16/12/2026

Run TV4 20261215T162455Z bàn giao sáu view cốt lõi cho 18 partition 2023–2025. Hai view dashboard_trend_detail và dashboard_aqi_daily không nằm trong gói export này; các ca kiểm thử mở rộng trước đó không được coi là bằng chứng hai view đã có trong handoff mới. Khi chạy demo trên export 18 partition, Dashboard phải hiển thị trạng thái chưa có dữ liệu cho phần mở rộng nếu chưa nhận được hai view đó. Việc nghiệm thu sáu trang trên export mới vẫn đang chờ TV5 thực hiện.
