# Chương 1 Tổng quan bài toán

## 1.1 Bài toán

Dữ liệu quan trắc chất lượng không khí được ghi ở nhiều trạm, theo nhiều thông số và thời điểm. Đồ án xây dựng quy trình thu thập, lưu trữ, kiểm tra và phân tích dữ liệu để trả lời ba câu hỏi. Mức đo thay đổi theo giờ, ngày và khu vực như thế nào? Những trạm nào có dữ liệu phù hợp với bộ lọc người dùng? Chất lượng dữ liệu đầu vào ảnh hưởng thế nào đến kết quả tổng hợp?

## 1.2 Phạm vi dữ liệu

Nguồn chính là dữ liệu mẫu quan trắc theo giờ của Hệ thống Chất lượng Không khí (AQS) thuộc Cơ quan Bảo vệ Môi trường Hoa Kỳ (US EPA). Đồ án sử dụng các năm 2020–2025 và sáu thông số gồm ozone, sulfur dioxide, carbon monoxide, nitrogen dioxide, PM2.5 và PM10. Bộ chính có 36 tệp ZIP, tổng dung lượng 1.397.053.515 byte. Site Listing và Monitor Listing cung cấp thông tin trạm và monitor. Dữ liệu AQI theo ngày theo hạt cung cấp chỉ số do EPA công bố cho phần phân tích AQI. [Danh mục EPA AirData](https://aqs.epa.gov/aqsweb/airdata/download_files.html)

## 1.3 Mục tiêu và kiến trúc

Quy trình bắt đầu bằng xác minh tệp nguồn và kiểm định cấu trúc. Dữ liệu hourly được nạp vào HDFS theo mã thông số và năm. Metadata trạm, monitor và Daily AQI được nạp vào MySQL, sau đó Java JDBC xuất dữ liệu quan hệ sang HDFS. Pig tạo dữ liệu Curated, Reject và báo cáo chất lượng; Flume thu log vận hành; Hive xây dựng các bảng và truy vấn tổng hợp. Dashboard Streamlit hiển thị xu hướng, bản đồ trạm, AQI và chất lượng dữ liệu. Airflow được nhóm triển khai làm công cụ điều phối kiểm định; DAG hiện hành có 5 task và đã nghiệm thu thành công 18 partition giai đoạn 2023–2025 trên máy SUN ngày 16/12/2026. Đây là kiểm định chỉ đọc các đầu ra hiện có, không phải thực thi lại ETL từ đầu. Nếu đề bài bắt buộc Sqoop/Oozie, nhóm cần có xác nhận của giảng viên về phương án Java JDBC/Airflow thay thế. [Kiến trúc và phân công](../README.md#kiến-trúc)

Kết quả phân tích cần giữ được mối liên hệ với thông số, đơn vị đo, vị trí và thời gian nguồn. Đối với số đo theo giờ, nhóm giữ cả thời gian địa phương và GMT để phục vụ đối chiếu. Đối với báo cáo AQI, đơn vị phân tích là hạt và ngày theo tệp EPA. [Mô tả định dạng dữ liệu EPA](https://aqs.epa.gov/aqsweb/airdata/FileFormats.html)

## 1.4 Tiêu chí kiểm tra đầu vào

Bộ hourly đạt yêu cầu thu thập khi có đủ sáu tệp cho mỗi năm, tổng dung lượng nén vượt 1.000.000.000 byte, các ZIP vượt kiểm tra tính toàn vẹn và mỗi tệp có SHA-256 để đối chiếu khi bàn giao. Nhóm đối chiếu thêm số dòng và các chỉ số chất lượng trên tập chạy thử trước khi tích hợp pipeline. [Manifest hourly](../01_Dataset/manifest/manifest_hourly.csv)


## 1.5 Kết quả thực hiện và phạm vi đánh giá

Bộ dữ liệu nguồn bao gồm 36 ZIP Hourly (2020–2025); nhóm đã tích hợp và nghiệm thu 18 phân vùng Curated/Hive (2023–2025) với 89.363.969 dòng input/valid, 0 reject và 0 duplicate candidates theo kết quả kiểm định. Hive cung cấp sáu view Parquet cho Dashboard Streamlit; bộ kiểm thử Dashboard đạt 11/11. DAG Airflow nghiệm thu đạt 5/5 task. Các chương tiếp theo trình bày cách thu thập, lưu trữ, xử lý, phân tích, kiểm định và trực quan hóa; Chương 9 tổng hợp các chỉ tiêu và giới hạn thực nghiệm. Không suy rộng kết quả 18 partition thành 36 partition đã xử lý.
