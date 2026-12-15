# Kế hoạch tích hợp và nghiệm thu N05 — cập nhật 16/12/2026

Tài liệu này thay thế lịch 8 ngày 08–15/12 đã qua. Các mốc cũ được giữ như lịch sử; không dùng chúng làm deadline hiện tại. Không tự đặt deadline mới khi nhóm chưa thống nhất.

## 1. Trạng thái tổng thể

| Workstream | Phạm vi hiện tại | Trạng thái | Bằng chứng / ghi chú |
|---|---|---|---|
| TV1 — Dataset | 36 ZIP Hourly, 2020–2025 | Đã bàn giao bộ nguồn/manifest | Manifest ghi 36 ZIP, 1.397.053.515 byte; kiểm định sâu phải nêu đúng phạm vi |
| TV2 — HDFS/MySQL/JDBC | 36 Hourly raw + 8 CSV bổ trợ + 3 bảng JDBC | Đã triển khai trên máy TV2 | Không nạp lại chỉ để tạo log mới; HDFS single DataNode |
| TV3 — Flume/Pig | 18 partition, 2023–2025 × 6 mã | Đã bàn giao trong phạm vi 18 | 89.363.969 input/valid, 0 reject, 0 duplicate candidates; 229 curated parts, 18 quality CSV, 18 Flume logs |
| TV4 — Hive | 18 partition | Đã nghiệm thu | 89.363.969 fact rows, 6 Parquet exports, 14.326 AQI events đối chiếu; dữ liệu ở Docker named volume |
| TV5 — Airflow | sample/sample_pm | Code đã tích hợp; live E2E còn chờ | DAG 10 task; không hỗ trợ full 18 partition |
| TV5 — Dashboard | 6 trang, 6 view cốt lõi | Chờ nghiệm thu trên export mới | Đã test trước đây với gói PM2.5 2020; chưa có evidence chạy UI trên export 18 partition |

**Phạm vi nguồn và phạm vi xử lý là hai khái niệm khác nhau:** 36 ZIP nguồn vẫn là dữ liệu đầu vào của đề tài; 18 partition là phạm vi Curated/Hive đã được chạy và nghiệm thu ở đợt hiện tại.

## 2. Ưu tiên công việc còn lại

| ID | Ưu tiên | Công việc | Chủ trì | Phối hợp | Điều kiện đầu vào | Bằng chứng phải lưu | Điều kiện đóng |
|---|---|---|---|---|---|---|---|
| P0-1 | P0 | Tạo venv Dashboard, cài requirements-lock, xác nhận import pandas/pyarrow/streamlit/plotly | TV5 | TV2 | Repo và Python hiện có | pip check, import probe, phiên bản Python/package | Dependencies cài xong trong venv, không thay Python hệ thống |
| P0-2 | P0 | Đọc sáu Parquet export mới, kiểm tra schema, row count và mã dạng chuỗi | TV5 | TV4, TV2 | Thư mục export TV4 và dependencies | schema/row-count report, lỗi đọc nếu có | Đọc được đủ sáu view, không mất số 0 đầu |
| P0-3 | P0 | Chạy sáu trang Dashboard trên export 18 partition | TV5 | TV4 | P0-2 đạt | ảnh từng trang, log, filter test, CSV tải xuống | Sáu trang hoạt động và số liệu khớp truy vấn/evidence TV4 |
| P0-4 | P0 | Chốt contract publisher: sáu view bắt buộc, hai view mở rộng tùy chọn | TV5 | TV4 | Data Contract và publisher hiện tại | diff, test bundle thiếu/đủ view | Thiếu view mở rộng không làm fail sáu view cốt lõi |
| P0-5 | P0 | Chốt cơ chế chuyển Parquet từ Docker host/volume tới Airflow worker | TV5 | TV4, TV2 | Xác định máy chạy Dashboard/Airflow và đường dẫn dùng chung | lệnh copy, checksum, log export | Worker đọc được đúng export; không giả định Docker volume là HDFS |
| P1-1 | P1 | Rà lại DAG 10 task và preflight trên máy tích hợp | TV5 | TV2, TV3, TV4 | Host có HDFS, MySQL/JDBC, Pig, Flume, HiveServer2/Beeline | DAG parse, import errors, preflight log, Graph/Grid | Preflight đạt với dịch vụ thật |
| P1-2 | P1 | Chạy một DAG sample hoặc sample_pm bằng dịch vụ thật | TV5 | TV2, TV3, TV4 | P1-1 đạt; target chưa tồn tại | DAG run ID, task logs, HDFS paths, Pig/Hive outputs | Các task chạy thật theo đúng run ID; không dùng mock |
| P1-3 | P1 | Thử retry xác minh Flume bằng agent thật có kiểm soát | TV5 | TV3, TV2 | Có môi trường demo an toàn và log thật | trạng thái up_for_retry, lần retry, log HDFS cùng run ID | Retry chuyển success sau khi Flume giao log thật |
| P1-4 | P1 | Xác nhận với giảng viên việc dùng Airflow thay Oozie và Java JDBC thay Sqoop nếu công cụ gốc bắt buộc | TV2 | Cả nhóm | Đề bài gốc và phương án đã triển khai | email/tin nhắn/xác nhận của giảng viên | Có câu trả lời; báo cáo mô tả đúng quyết định |
| P1-5 | P1 | Rà soát tài liệu TV1–TV5 và báo cáo | TV2 | TV1–TV5 | P0-1 đến P0-5 có kết quả | bảng đối chiếu số liệu, danh sách file/chương | Không còn câu ghi 36 Curated hoặc Airflow full đã xong |
| P2-1 | P2 | Cân nhắc tích hợp Hive trực tiếp HDFS thay vì stage vào Docker volume | TV4 | TV2 | Chỉ làm nếu yêu cầu đồ án/giảng viên cần | fs.defaultFS, cấu hình mạng, truy vấn thật, log | Chỉ đánh dấu đạt sau khi container đọc được HDFS thật |
| P2-2 | P2 | Mở rộng Airflow cho 18 partition hoặc full 36 nếu nhóm quyết định cần | TV5 | TV3, TV4, TV2 | Chốt partition contract, thời gian chạy, retry và tránh ghi đè | thiết kế DAG, test, log theo partition | Chỉ nhận khi có run thật và đủ output; không suy từ manifest |

## 3. Lệnh P0-1: chuẩn bị Dashboard environment

Lỗi vừa gặp trên máy TV2 là Python 3.12.3 chưa có pandas. Không phải lỗi Parquet. Tạo venv riêng từ gốc repo:

~~~bash
cd ~/bigdata_N05_tv2_full_review
python3 -m venv 09_Dashboard/.venv-linux
source 09_Dashboard/.venv-linux/bin/activate
python -m pip install --upgrade pip
python -m pip install -r 09_Dashboard/requirements-lock.txt
python -m pip check
python -c "import pandas, pyarrow, streamlit, plotly; print('DASHBOARD_DEPS_OK')"
~~~

Sau đó đặt đường dẫn dữ liệu và chạy test:

~~~bash
export AQ_DASHBOARD_DATA_DIR="$PWD/11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z"
cd 09_Dashboard
python -m unittest discover -s tests -v
~~~

Nếu package cài lỗi, lưu toàn bộ output pip và Python version; không cài package vào system Python bằng sudo.

## 4. Danh mục kiểm tra Dashboard trên dữ liệu mới

1. Sáu thư mục view tồn tại và không rỗng.
2. Parquet từng part file đọc được; station map đọc đủ chín part.
3. Mã state/county/site/parameter/POC vẫn là chuỗi, giữ số 0 đầu.
4. KPI và số dòng đối chiếu với kết quả TV4.
5. Trend lọc theo parameter và units; không gộp các đơn vị khác nhau.
6. Station map có tọa độ hợp lệ, không tạo điểm từ tọa độ null.
7. AQI events giữ đúng grain hạt/ngày và khoảng sự kiện.
8. Data quality hiển thị đúng 18 file/partition của phạm vi hiện tại; 0 reject, 0 duplicate candidates.
9. Pipeline status thể hiện snapshot log, không giả làm trạng thái Airflow đang chạy.
10. Hai view mở rộng trend_detail và aqi_daily nếu chưa có thì hiển thị trạng thái chưa có dữ liệu; không làm lỗi các trang cốt lõi.
11. Tải CSV từ các bộ lọc và đọc lại CSV để đối chiếu số dòng.
12. Lưu ảnh và report test dưới 10_Evidence/TV5 với timestamp/run ID.

## 5. Danh mục kiểm tra Airflow thật

- DAG import không lỗi; 10 task và dependency đúng.
- Scope được chọn là sample hoặc sample_pm; không truyền full.
- Preflight kiểm tra đúng dịch vụ thật trên worker.
- Flume agent chạy độc lập và dùng đúng spool.
- MySQL đã có dữ liệu, tài khoản reader và Connector/J sẵn sàng trước DAG.
- HDFS, HiveServer2 và Beeline dùng đúng host/path.
- Mỗi log có cùng AQ_RUN_ID; không đọc log của run cũ.
- Không ghi đè curated/reject partition đã tồn tại.
- Lưu Graph/Grid, task log, exit code, HDFS listing, số dòng Hive và thời gian chạy.
- Retry phải dùng Flume agent thật; JSONL giả lập chỉ là unit/integration test, không phải bằng chứng vận hành.

## 6. Rủi ro và quyết định kỹ thuật

| Rủi ro | Hiện trạng | Cách xử lý |
|---|---|---|
| Dashboard không có dependencies | Python hệ thống 3.12.3 thiếu pandas | Dùng venv và requirements-lock |
| TV4 export 6 nhưng publisher yêu cầu 8 | Contract chưa đồng bộ | Sáu view cốt lõi bắt buộc; hai view mở rộng tùy chọn hoặc tạo đủ |
| Docker volume không phải HDFS | URI Hive là file:/air_quality | Copy host export có checksum hoặc triển khai kết nối HDFS thật |
| Airflow chỉ sample/sample_pm | DAG enum không có full | Không tuyên bố full; mở rộng sau khi thiết kế và test |
| Retry Flume chưa có evidence thật | Test mock/JSONL đã có | Chạy ca retry có kiểm soát trên agent thật |
| Thay thế Oozie/Sqoop | Cần xác nhận nếu đề bài bắt buộc | TV2 xin xác nhận và lưu lại |
| HDFS single DataNode | Một DataNode, 18 under-replicated blocks | Ghi rõ giới hạn; không gọi là HA/distributed multi-node |

## 7. Các mốc cũ

Các mốc 08–15/12/2026 trong workbook cũ đã qua. Giữ chúng để truy vết lịch sử, nhưng không tiếp tục gán trạng thái "sắp đến hạn". Từ 16/12 trở đi, nhóm dùng các mã P0/P1/P2 trong tài liệu này và tự thống nhất deadline thực tế trước khi ghi vào lịch.

## 8. Nguyên tắc cập nhật tiến độ

Mỗi công việc chỉ chuyển sang hoàn thành khi có:
- Người chịu trách nhiệm xác nhận.
- File/log/ảnh hoặc output thật.
- Run ID hoặc phiên bản dữ liệu.
- Lệnh kiểm tra có thể chạy lại.
- Số liệu và phạm vi rõ ràng.

Không ghi hoàn thành chỉ vì mã nguồn đã merge, file đã có trên Drive hoặc unit test mock đã pass.
