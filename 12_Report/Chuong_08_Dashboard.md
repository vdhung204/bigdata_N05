# Chương 8 Thiết kế, xây dựng và hướng dẫn Dashboard

*Bản nháp kỹ thuật của TV5. Hình và kết quả đối chiếu sẽ lấy từ export thật của lần chạy nghiệm thu.*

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

Đồ thị xu hướng giữ riêng mã thông số, đơn vị đo và múi giờ trước khi hiển thị thống kê đã tính ở Hive. Daily AQI được phân tích theo mã bang và hạt. `defining_site` là trạm xác định AQI tại một ngày. Với đợt nhiều ngày, báo cáo diễn giải kết quả theo nhóm ngày liên tiếp và theo ngưỡng đã ghi trong phương pháp phân tích.

## 8.4 Kiểm thử và demo

Các kiểm thử phát triển bao phủ khả năng mở ứng dụng khi chưa có export, hiển thị sáu trang với tệp kiểm thử tạm thời, lọc theo hạt, giữ mã chuỗi và hiển thị nút tải ở hai trang. Khi nhận export thật, đối chiếu số mẫu, đơn vị, kỳ tổng hợp và một trường hợp AQI với truy vấn Hive. Lưu sáu ảnh giao diện, phạm vi lọc, lượt chạy và bảng số liệu dùng để đối chiếu. [Kiểm thử Dashboard](../09_Dashboard/tests/test_dashboard.py)

Phần trình bày có hai slide. Slide đầu trình bày chuỗi task và minh chứng run/retry. Slide thứ hai minh họa khi nào dùng từng trang Dashboard và số liệu được lấy từ đâu. Trong demo, mở lượt chạy mẫu trong Airflow, xem log bước export, mở đúng thư mục kết quả trên Dashboard, lọc một thông số ở trang Xu hướng rồi tải CSV. Tiếp theo chọn một hạt ở trang AQI và kiểm tra phạm vi ở trang Chất lượng dữ liệu.
