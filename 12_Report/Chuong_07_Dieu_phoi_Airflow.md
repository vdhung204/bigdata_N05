# Chương 7. Điều phối kiểm định bằng Apache Airflow

*TV5 phụ trách mã nguồn DAG và Dashboard; TV2 trực tiếp triển khai, tích hợp và chạy nghiệm thu trên máy SUN.*

## 7.1. Vai trò và môi trường triển khai

Apache Airflow được sử dụng để quản lý quan hệ phụ thuộc giữa các tác vụ, theo dõi trạng thái thực thi và lưu nhật ký theo từng lượt chạy. Hệ thống triển khai Airflow 3.4.0 với Python 3.11 trên Ubuntu 24.04 chạy trong WSL2. Scheduler phân phối tác vụ qua LocalExecutor, DAG processor nạp định nghĩa DAG và API server cung cấp dữ liệu trạng thái cho giao diện Airflow và Streamlit.

Phiên bản ban đầu của nhóm có 10 tác vụ điều phối xử lý dữ liệu mẫu PM2.5 hoặc PM2.5 và PM10 năm 2020. Sau khi TV2 tích hợp kết quả TV3 và TV4 cho 18 phân vùng, nhóm chuyển sang DAG nghiệm thu chỉ đọc nhằm kiểm tra dữ liệu đã hoàn thành mà không phải tính toán lại. DAG chính vẫn giữ định danh `epa_air_quality_pipeline`; DAG kiểm định thử nghiệm riêng được chuyển ra thư mục archive. Mã nguồn hiện hành được merge vào main tại commit `dca18d2`.

## 7.2. Phạm vi và cấu hình DAG

Phạm vi nghiệm thu gồm ba năm 2023–2025 và sáu mã thông số EPA: 42101 (CO), 42401 (SO₂), 42602 (NO₂), 44201 (O₃), 81102 (PM10), 88101 (PM2.5). Tổng số tổ hợp năm–thông số là 3 × 6 = 18 phân vùng. Phạm vi này khác với 36 ZIP hourly nguồn thuộc giai đoạn 2020–2025.

| Thuộc tính | Cấu hình | Ý nghĩa |
|---|---|---|
| dag_id | epa_air_quality_pipeline | Định danh thống nhất |
| schedule | None | Kích hoạt thủ công |
| catchup | False | Không tạo lượt chạy bù |
| max_active_runs | 1 | Chỉ một lượt nghiệm thu hoạt động |
| max_active_tasks | 2 | Giới hạn hai tác vụ đồng thời để giảm tải SUN |
| retries | 0 | Không tự lặp tác vụ lỗi |
| Operator | BashOperator | Gọi chương trình kiểm định Python |

Các tác vụ dùng chung script `validate_existing_tv4_handoff.py` và truyền lựa chọn kiểm định tương ứng. Biến `AQ_RUN_ID` lấy từ run_id của Airflow, được bảo toàn khi nạp môi trường `n05_pipeline.env`. Kết quả được lưu trong thư mục riêng theo lượt chạy; mật khẩu và token không thuộc mã nguồn.

## 7.3. Thiết kế và chức năng các tác vụ

~~~mermaid
flowchart TD
    H[Kiểm định HDFS và quality 18 partition] --> E[Tổng hợp minh chứng]
    V[Kiểm định Hive 18 partition] --> E
    D[Kiểm định 6 Parquet Dashboard] --> E
    F[Kiểm định 18 Flume JSONL] --> E
~~~

Bốn tác vụ đầu không phụ thuộc lẫn nhau; Scheduler thực hiện tối đa hai tác vụ đồng thời. Tác vụ tổng hợp chỉ được thực hiện khi cả bốn tác vụ kiểm định thành công.

| Task ID | Nội dung kiểm định | Timeout |
|---|---|---:|
| validate_hdfs_curated_quality_18 | Kiểm tra 18 thư mục curated, 229 part files, dung lượng theo stage manifest, 18 quality CSV và reject | 15 phút |
| validate_hive_partitions_quality_18 | Kiểm tra 18 staging/fact partition, quality summary, số dòng input/valid/reject/duplicate và KPI | 10 phút |
| validate_dashboard_parquet_6 | Đọc sáu view bằng PyArrow, kiểm tra số file, tên/thứ tự cột, số dòng so với Hive, khóa trạm và nhóm trạng thái pipeline | 10 phút |
| validate_flume_jsonl_18 | Đọc 18 JSONL hiện hữu, xác minh sự kiện Pig SUCCESS theo lượt chạy và tệp | 10 phút |
| publish_validation_evidence | Tổng hợp JSON và Markdown theo run ID | 3 phút |

Kiểm định HDFS dùng các lệnh đọc metadata và tệp chất lượng; kiểm định Hive dùng SHOW PARTITIONS và SELECT trên các bảng tổng hợp. Hive TV4 lưu dữ liệu trong Docker named volume với URI file:/air_quality, không phải đọc trực tiếp WSL HDFS. DAG không gọi lại script ingestion, JDBC import, Pig cleaning, Flume agent, Hive DDL/INSERT/LOAD hoặc export Dashboard.

## 7.4. Kiểm thử, xử lý lỗi và nghiệm thu

Trước khi chạy, TV2 biên dịch Python, chạy bốn unit test và kiểm tra lỗi import DAG. Các kiểm thử đều đạt. Trong quá trình tích hợp, các phiên Airflow chạy chồng lấn làm cổng API 8080 bị chiếm và Scheduler không duy trì được heartbeat. Nhóm dừng các tiến trình trùng, khởi động lại một phiên standalone thống nhất và xác nhận Scheduler hoạt động. Sau khi khởi động lại WSL, HDFS và Hive cần được khởi động riêng trước khi nghiệm thu.

Lượt nghiệm thu ngày 16/12 ban đầu có HDFS, Hive và Flume đạt nhưng Dashboard thất bại do kích thước Parquet khác manifest. Ví dụ, KPI có 2.950 byte thay vì 2.982 byte. Nhóm đối chiếu trực tiếp Parquet trên máy SUN với bản export Docker và số dòng từ Hive. Cả sáu view đọc được, số lượng file và số dòng khớp; pipeline status đã được cập nhật so với snapshot cũ. Validator được sửa để lưu sai lệch byte dưới dạng thông tin truy vết, không sửa manifest gốc. Sai lệch số file, cấu trúc cột, số dòng hoặc nhóm trạng thái vẫn làm tác vụ thất bại. Việc đối chiếu này không phải phép so sánh từng giá trị của toàn bộ sáu bảng.

## 7.5. Kết quả thực nghiệm cuối cùng

Lượt chạy `manual__tv5_final_acceptance_20261216T044502Z` bắt đầu lúc 11:45:08 và kết thúc lúc 11:48:28 ngày 16/12/2026 (UTC+7), thời gian khoảng 3 phút 21 giây.

| Tác vụ | Thời gian gần đúng | Kết quả |
|---|---:|---|
| HDFS | 198,8 giây | SUCCESS |
| Hive | 49,6 giây | SUCCESS |
| Dashboard | 28,6 giây | SUCCESS |
| Flume | 68,8 giây | SUCCESS |
| Tổng hợp minh chứng | 0,6 giây | SUCCESS |

Thời gian toàn DAG không bằng tổng thời gian năm tác vụ vì có các tác vụ chạy song song. Kết quả tổng hợp xác nhận 18 phân vùng, 89.363.969 dòng input và valid, 0 reject và 0 duplicate candidates theo hồ sơ kiểm định. Các số liệu này không phải số dòng được xử lý mới trong lượt Airflow.

Minh chứng được lưu tại [thư mục nghiệm thu](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/), gồm hdfs.json, hive.json, dashboard.json, flume.json, summary.json và summary.md. Khi trình diễn, mở Grid của DAG chính, chọn đúng run ID, xem trạng thái năm tác vụ và log từng bước; đối chiếu summary với trang trạng thái pipeline của Streamlit. Ảnh Grid và ảnh Dashboard phiên bản cuối cần được chụp thực tế, không thay bằng ảnh từ lượt mẫu.

## 7.6. Kết luận chương

Airflow đã điều phối thành công quá trình kiểm định dữ liệu hiện có của 18 phân vùng. Kết quả giúp nhóm xác nhận các tầng lưu trữ, phân tích, log và trực quan hóa có đầu ra đáp ứng tiêu chí nghiệm thu, đồng thời tránh chạy lại gần 90 triệu bản ghi. Giới hạn của phương án là chưa chứng minh Airflow trực tiếp thực thi toàn bộ ETL từ RAW đến Dashboard hay retry Flume bằng agent thật. Đây là phạm vi phát triển tiếp theo, không phải kết quả đã đạt của lượt nghiệm thu.

**Tài liệu kỹ thuật:** [DAG](../08_Airflow/dags/epa_air_quality_pipeline.py), [validator](../08_Airflow/scripts/validate_existing_tv4_handoff.py), [hướng dẫn Airflow](../08_Airflow/README.md), [summary](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/summary.md).
