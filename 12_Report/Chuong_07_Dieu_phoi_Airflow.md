# Chương 7 Điều phối pipeline bằng Apache Airflow

*Bản nháp kỹ thuật của TV5. Kết quả tích hợp sẽ được cập nhật sau lần chạy trên máy demo.*

## 7.1 Vai trò và môi trường vận hành

Apache Airflow quản lý thứ tự, trạng thái và log của các công đoạn. Các tác vụ gọi script trên worker Linux qua BashOperator. HDFS lưu dữ liệu, JDBC lấy dữ liệu quan hệ, Pig xử lý, còn Hive tạo bảng và các kết quả tổng hợp. Cấu hình TV5 kiểm tra dùng Airflow 3.4.0 và Python 3.11 trên WSL2. Việc dùng Airflow cho phần điều phối của đề bài cần xác nhận với giảng viên theo phương án chung của nhóm. [Mã DAG](../08_Airflow/dags/epa_air_quality_pipeline.py) · [Hướng dẫn chạy](../08_Airflow/README.md)

## 7.2 Phạm vi và trình tự tác vụ

DAG chạy thủ công ở phạm vi `sample` gồm PM2.5 năm 2020 hoặc `sample_pm` gồm PM2.5 và PM10 năm 2020. Cả hai dùng tám tệp bổ trợ. Bước Pig chạy riêng từng thông số, giữ cùng ID Airflow để đối chiếu log. Manifest còn hỗ trợ kiểm tra phạm vi full 36 ZIP hourly. Mỗi lần chỉ có một DAG run hoạt động để hạn chế ghi đồng thời vào cùng đích. [Hợp đồng dữ liệu](../00_Docs/DATA_CONTRACT.md)

| Thứ tự | Tác vụ | Tiêu chí kiểm tra |
|---|---|---|
| 1 | `validate_input` | Manifest đủ mục theo phạm vi, tên tệp, URL, dung lượng khai báo và SHA-256 hợp lệ. |
| 2–3 | `upload_raw_hdfs`, `jdbc_import` | Ingestion kiểm SHA-256 ZIP và HDFS. JDBC kiểm ba tệp export theo header và số dòng. |
| 4 | `pig_clean` | Pig tạo và công bố curated, reject và báo cáo chất lượng sau khi đối chiếu. |
| 5 | `verify_flume_logs` | Kiểm đủ log thành công của HDFS, JDBC và Pig thuộc đúng lượt chạy. |
| 6–7 | `hive_load`, `hive_analysis` | Hive nạp Dimension và Daily AQI, sau đó phân tích Hourly và xuất các view. |
| 8–9 | `validate_outputs`, `export_dashboard` | Kiểm HDFS, đối chiếu số liệu và log trên Hive, sau đó tải và công bố đủ tám thư mục Parquet cho sáu trang Dashboard. |

## 7.3 Theo dõi và xử lý lỗi

Mỗi task dùng chung `AQ_RUN_ID`; từng job có `job_id` để đối chiếu log sản sinh ở HDFS và JDBC. Flume hoạt động độc lập. Nếu log đang chờ chuyển, task kiểm Flume có thể retry. Các bước ghi dữ liệu chuyển sang lỗi khi lệnh thoát với mã khác 0 và được kiểm tra trước khi chạy lại. Mỗi task có giới hạn thời gian. Quản trị viên chuẩn bị Hadoop, MySQL/JDBC và Flume trước khi kích hoạt DAG. [Cấu hình mẫu](../08_Airflow/pipeline.env.example)

## 7.4 Kiểm thử và kết quả tích hợp

Đã nạp DAG và chạy tác vụ kiểm tra manifest ở môi trường phát triển. Kiểm tra wrapper bằng HDFS và Beeline mô phỏng xác nhận thứ tự truy vấn, điều kiện log theo `AQ_RUN_ID` và khả năng công bố đủ sáu thư mục Parquet. Trong `airflow dags test`, tác vụ kiểm Flume chuyển `up_for_retry` khi đầu vào mô phỏng chỉ có log của lượt cũ và đạt ở lần hai với 11 job của lượt hiện tại. Bước nghiệm thu toàn tuyến cần môi trường có HDFS, MySQL/JDBC, Pig, Flume và HiveServer2. Khi chạy, lưu Graph/Grid, log cùng run ID, thời gian thực thi và kết quả đối chiếu curated, reject và Hive. [Minh chứng TV5](../10_Evidence/TV5/README.md)
