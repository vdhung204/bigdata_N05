# Chương 7 Điều phối pipeline bằng Apache Airflow

*Bản nháp kỹ thuật của TV5. Kết quả tích hợp sẽ được cập nhật sau lần chạy trên máy demo.*

## 7.1 Vai trò và môi trường vận hành

Apache Airflow quản lý thứ tự, trạng thái và log của các công đoạn. Các tác vụ gọi script trên worker Linux qua BashOperator. HDFS lưu dữ liệu, JDBC lấy dữ liệu quan hệ, Pig xử lý, còn Hive tạo bảng và các kết quả tổng hợp. Cấu hình TV5 kiểm tra dùng Airflow 3.4.0 và Python 3.11 trên WSL2. Việc dùng Airflow cho phần điều phối của đề bài cần xác nhận với giảng viên theo phương án chung của nhóm. [Mã DAG](../08_Airflow/dags/epa_air_quality_pipeline.py) · [Hướng dẫn chạy](../08_Airflow/README.md)

## 7.2 Phạm vi và trình tự tác vụ

DAG chạy thủ công, mặc định ở phạm vi `sample` gồm PM2.5 năm 2020 và tám tệp bổ trợ. Phạm vi `full` sử dụng 36 ZIP hourly và tám tệp bổ trợ. Cả hai chế độ đều tham chiếu manifest của TV1. Mỗi lần chỉ có một DAG run hoạt động để hạn chế ghi đồng thời vào cùng đích. [Hợp đồng dữ liệu](../00_Docs/DATA_CONTRACT.md)

| Thứ tự | Tác vụ | Tiêu chí kiểm tra |
|---|---|---|
| 1 | `validate_input` | Manifest đủ mục theo phạm vi, tên tệp, URL, dung lượng khai báo và SHA-256 hợp lệ. |
| 2–3 | `upload_raw_hdfs`, `jdbc_import` | Ingestion kiểm SHA-256 ZIP và HDFS. JDBC kiểm ba tệp export theo header và số dòng. |
| 4 | `verify_flume_logs` | Đọc log đã chuyển lên HDFS. Đủ bản ghi thành công của các ZIP và JDBC thuộc đúng lượt chạy. |
| 5–7 | `pig_clean`, `hive_load`, `hive_analysis` | Pig tạo curated, reject và thông tin kiểm định. Hive nạp hoặc xác minh bảng và chạy phân tích. |
| 8–9 | `validate_outputs`, `export_dashboard` | Kiểm lại HDFS và đầu ra Hive. Chỉ công bố thư mục export khi có đủ sáu tệp. |

## 7.3 Theo dõi và xử lý lỗi

Mỗi task dùng chung `AQ_RUN_ID`; từng job có `job_id` để đối chiếu log sản sinh ở HDFS và JDBC. Flume hoạt động độc lập. Nếu log đang chờ chuyển, task kiểm Flume có thể retry. Các bước ghi dữ liệu chuyển sang lỗi khi lệnh thoát với mã khác 0 và được kiểm tra trước khi chạy lại. Mỗi task có giới hạn thời gian. Quản trị viên chuẩn bị Hadoop, MySQL/JDBC và Flume trước khi kích hoạt DAG. [Cấu hình mẫu](../08_Airflow/pipeline.env.example)

## 7.4 Kiểm thử và kết quả tích hợp

Đã nạp DAG và chạy tác vụ kiểm tra manifest ở môi trường phát triển. Khi tích hợp, chạy mẫu, lưu Graph/Grid, log theo cùng `AQ_RUN_ID`, và đối chiếu số dòng curated, reject và các kết quả Hive. Tạo một ca lỗi có kiểm soát tại bước chờ log Flume và ghi lại trạng thái retry. Báo cáo thời gian và kết quả theo đúng phạm vi đã chạy. [Minh chứng TV5](../10_Evidence/TV5/README.md)
