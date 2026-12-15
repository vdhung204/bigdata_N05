# Minh chứng TV3

**Phân định trách nhiệm:** TV3 chuẩn bị và phát triển mã nguồn Flume/Pig, fixture, cấu hình, schema và các lượt chạy mẫu thành phần được liệt kê dưới đây. TV2 là người tiếp nhận, tích hợp các thành phần TV3 với môi trường HDFS/JDBC chung và trực tiếp chạy batch tích hợp trên máy SUN. Vì vậy, các run mẫu/fixture bên dưới chứng minh quá trình phát triển và kiểm tra thành phần; kết quả batch tích hợp phải đối chiếu thêm evidence TV2, run ID tích hợp và log HDFS tương ứng. TV3 vẫn là người chịu trách nhiệm giải thích logic, kiểm tra schema và hỗ trợ sửa lỗi thuộc phần Flume/Pig.

Mỗi thư mục `runs/<run_id>/` chứa `run.txt` ghi phạm vi và đường dẫn, log Pig hoặc Flume, bảng CSV đọc lại từ output, và đối chiếu số dòng nếu pipeline Pig hoàn tất. Không dùng các tập test tổng hợp để suy ra chất lượng dữ liệu EPA.

| Run ID | Phạm vi | Trạng thái đã kiểm tra |
| --- | --- | --- |
| `tv3_20261211T181328Z_34979` | Fixture ngày và tọa độ | 5/2/3; `INVALID_DATE`, `INVALID_COORDINATE` và các lý do khác được giữ trên reject |
| `tv3_20261211T181355Z_35527` | 10.000 dòng local với quy tắc mới | 10.000/10.000/0; đọc lại curated/reject 24/29 cột |
| `tv3_20261211T181419Z_36053` | PM2.5 2020 đầy đủ với ngày Gregorian và khoảng tọa độ | 7.528.605/7.528.605/0; invalid_date=0, invalid_coordinate=0, đọc lại 24/29 cột, fsck `HEALTHY` |
| `tv3_20261211T181419Z_36053/hive_csv_v1` | Chạy lại từ annotated để bàn giao Hive | 7.528.605/7.528.605/0; curated 23 cột vật lý, reject 29 cột, quality 9 cột; đã xuất bản path chính thức và fsck `HEALTHY` |
| `tv3_20261212T035356Z_1277` | 10.000 dòng local theo schema Hive | 10.000/10.000/0; đọc lại curated/reject 23/29 cột |
| `tv3_20261212T035417Z_1806` | Fixture lỗi theo schema Hive | 5/2/3; đọc lại curated/reject 23/29 cột |
| `tv3_flume_20261211T165837Z_24472` | Log ingestion TV2 thật | HDFS nhận file 334 byte; `cmp` với nguồn thành công |
| `tv3_flume_20261211T182912Z_39301` | Log Pig của run kiểm định ngày/tọa độ chặt | HDFS nhận file; `cmp` với nguồn thành công |
| `tv3_flume_20261212T041527Z_373` | Log Pig của bản bàn giao Hive | Flume đưa event SUCCESS 369 byte trực tiếp dưới `/air_quality/logs/flume/`; `cmp` với nguồn thành công |

Run gốc `/air_quality/tv3_runs/tv3_20261211T181419Z_36053/` được giữ để audit. Bản bàn giao TV4 nằm tại `runs/tv3_20261211T181419Z_36053/hive_csv_v1/`; xem `published_paths.txt`, `row_count_reconciliation.txt`, `hive_quality_summary.csv` và `published_curated_fsck.txt`. Hai log thử ban đầu khi xuất bản có lỗi metadata/thông điệp đã được gỡ khỏi thư mục HDFS gốc TV4 đọc; log cuối là run `tv3_flume_20261212T041527Z_373`. Hive chưa được chạy trên máy TV3; TV4 cần đối chiếu truy vấn thật trước khi nghiệm thu tích hợp.

`environment_check.txt` ghi phiên bản Java, Hadoop, Pig, Flume và trạng thái tiến trình/dung lượng tại lúc kiểm tra. Các số liệu cuối cùng của mỗi run phải lấy từ report và `row_count_reconciliation.txt`, không chỉ từ dòng `Success!` trong log.
