# Kế hoạch tích hợp và nghiệm thu N05 — cập nhật 16/12/2026

Tài liệu này thay thế lịch 8 ngày 08–15/12 đã qua. Các mốc cũ được giữ như lịch sử; không dùng chúng làm deadline hiện tại. Không tự đặt deadline mới khi nhóm chưa thống nhất.

## 1. Trạng thái tổng thể

| Workstream | Phạm vi hiện tại | Trạng thái | Bằng chứng / ghi chú |
|---|---|---|---|
| TV1 — Dataset | 36 ZIP Hourly, 2020–2025 | Đã bàn giao bộ nguồn/manifest | Manifest ghi 36 ZIP, 1.397.053.515 byte; kiểm định sâu phải nêu đúng phạm vi |
| TV2 — HDFS/MySQL/JDBC + tích hợp | 36 Hourly raw + 8 CSV bổ trợ + 3 bảng JDBC; tiếp nhận, ghép, cấu hình và chạy phần TV3/TV4 trên máy SUN | Đã triển khai và là đầu mối vận hành tích hợp | Không nạp lại raw chỉ để tạo log mới; TV2 tiếp tục là máy tích hợp TV5; HDFS single DataNode |
| TV3 — Flume/Pig | Script, cấu hình, fixture và các lượt chạy mẫu Flume/Pig | Đã bàn giao thành phần/mẫu; TV2 thực hiện tích hợp và chạy batch trên SUN | 18 partition trong kết quả tích hợp; 89.363.969 input/valid, 0 reject, 0 duplicate candidates; 229 curated parts, 18 quality CSV, 18 Flume logs |
| TV4 — Hive | DDL/HiveQL, Docker Compose, query/analytics và các lượt chạy mẫu | Đã bàn giao thành phần/mẫu; TV2 thực hiện tích hợp và chạy Hive trên SUN | 18 partition; 89.363.969 fact rows, 6 Parquet exports, 14.326 AQI events đối chiếu; dữ liệu ở Docker named volume |
| TV5 — Airflow | DAG 10 task, scope sample/sample_pm | Code đã tích hợp; TV2 sẽ triển khai/chạy trên SUN, live E2E còn chờ | Không hỗ trợ full 18 partition; TV5 hỗ trợ code và review |
| TV5 — Dashboard | 6 trang, 6 view cốt lõi; 2 view mở rộng optional | **Đã kiểm thử trên SUN** bằng export TV4 18 partition | 11/11 test PASS ngày 16/12/2026; kiểm tra tự động cả sáu trang, 18 quality rows, 89.363.969 input/valid rows và 14.326 AQI events. Ảnh/kiểm tra trực quan sau sửa giao diện và thao tác CSV cuối cùng còn cần capture |

**Phạm vi nguồn và phạm vi xử lý là hai khái niệm khác nhau:** 36 ZIP nguồn vẫn là dữ liệu đầu vào của đề tài; 18 partition là phạm vi Curated/Hive đã được chạy và nghiệm thu ở đợt hiện tại.

## 2. Ưu tiên công việc còn lại

| ID | Ưu tiên | Công việc | Chủ trì | Phối hợp | Điều kiện đầu vào | Bằng chứng phải lưu | Điều kiện đóng |
|---|---|---|---|---|---|---|---|
| P0-1 | P0 | Khôi phục Python venv trên máy SUN (cài python3.12-venv), cài requirements-lock, xác nhận import pandas/pyarrow/streamlit/plotly | TV2 | TV5 | Ubuntu SUN, repo và Python 3.12.3 | pip check, import probe, phiên bản Python/package | Dependencies cài xong trong venv riêng, không thay Python hệ thống |
| P0-2 | P0 | TV2 chạy kiểm tra sáu Parquet trên SUN, TV5 xác nhận data-access code; TV4 xác nhận schema và ý nghĩa số liệu | TV2 | TV5, TV4 | Thư mục export TV4 và venv Dashboard | Kết quả test `test_tv4_full_export_18_partitions_on_all_six_pages` ngày 16/12/2026: 11/11 test PASS | **Đạt kiểm thử tự động** trên export 18 partition; cần TV4 xác nhận nội dung/đơn vị nếu còn thay đổi schema |
| P0-3 | P0 | TV2 triển khai/chạy sáu trang Dashboard trên export 18 partition ở SUN; TV5 hỗ trợ sửa ứng dụng và kiểm tra chức năng | TV2 | TV5, TV4 | P0-2 đạt | 11/11 test PASS; ảnh sáu trang sau sửa UI, filter test và CSV tải xuống còn cần lưu | **Đạt kiểm thử tự động**; chờ nghiệm thu trực quan cuối và evidence ảnh/CSV |
| P0-4 | P0 | Sửa contract publisher: sáu view bắt buộc, hai view mở rộng tùy chọn | TV5 | TV2, TV4 | Data Contract và publisher hiện tại | PR #9 đã merge main; GitHub Actions run #18 và unit tests publisher PASS | **Đạt ở mức mã nguồn/unit test**; lần copy local source và checksum bundle trên SUN cần ghi riêng nếu dùng publisher trong Airflow |
| P0-5 | P0 | Chốt và triển khai cơ chế chuyển Parquet từ Docker host/volume tới máy SUN chạy Dashboard/Airflow | TV2 | TV4, TV5 | Export trên host/volume và xác định đường dẫn dùng chung | lệnh copy, checksum, log export | Máy SUN đọc đúng export; không giả định Docker volume là HDFS |
| P1-1 | P1 | TV5 rà code DAG/preflight; TV2 cấu hình và chạy preflight trên máy SUN | TV2 | TV5, TV3, TV4 | SUN có HDFS, MySQL/JDBC, Pig, Flume, HiveServer2/Beeline | DAG parse, import errors, preflight log, Graph/Grid | Preflight đạt với dịch vụ thật trên SUN |
| P1-2 | P1 | TV2 triển khai và chạy DAG sample/sample_pm trên SUN; TV5 phụ trách DAG và phối hợp sửa lỗi | TV2 | TV5, TV3, TV4 | P1-1 đạt; target chưa tồn tại | DAG run ID, task logs, HDFS paths, Pig/Hive outputs | Các task chạy thật theo đúng run ID; không dùng mock |
| P1-3 | P1 | TV2 vận hành ca retry Flume thật trên SUN; TV5 cấu hình task retry, TV3 hỗ trợ agent/spool | TV2 | TV5, TV3 | Có môi trường demo an toàn và log thật | trạng thái up_for_retry, lần retry, log HDFS cùng run ID | Retry chuyển success sau khi Flume giao log thật |
| P1-4 | P1 | Xác nhận với giảng viên việc dùng Airflow thay Oozie và Java JDBC thay Sqoop nếu công cụ gốc bắt buộc | TV2 | Cả nhóm | Đề bài gốc và phương án đã triển khai | email/tin nhắn/xác nhận của giảng viên | Có câu trả lời; báo cáo mô tả đúng quyết định |
| P1-5 | P1 | Rà soát tài liệu TV1–TV5 và báo cáo | TV2 | TV1–TV5 | P0-1 đến P0-5 có kết quả | bảng đối chiếu số liệu, danh sách file/chương | Không còn câu ghi 36 Curated hoặc Airflow full đã xong |
| P2-1 | P2 | Cân nhắc tích hợp Hive trực tiếp HDFS thay vì stage vào Docker volume | TV4 | TV2 | Chỉ làm nếu yêu cầu đồ án/giảng viên cần | fs.defaultFS, cấu hình mạng, truy vấn thật, log | Chỉ đánh dấu đạt sau khi container đọc được HDFS thật |
| P2-2 | P2 | Mở rộng Airflow cho 18 partition hoặc full 36 nếu nhóm quyết định cần | TV5 | TV3, TV4, TV2 | Chốt partition contract, thời gian chạy, retry và tránh ghi đè | thiết kế DAG, test, log theo partition | Chỉ nhận khi có run thật và đủ output; không suy từ manifest |

## 3. Lệnh P0-1: chuẩn bị Dashboard environment

Lỗi trên máy SUN: Python 3.12.3 chưa có pandas và lần tạo venv thất bại vì hệ thống thiếu `ensurepip` (`python3.12-venv`). Đây là lỗi gói hệ thống hỗ trợ tạo venv, chưa phải lỗi Parquet. Chạy từ gốc repo:

~~~bash
cd ~/bigdata_N05_tv2_full_review
sudo apt update
sudo apt install -y python3.12-venv
# Chỉ xóa venv tạo dở bởi lần chạy thất bại trước đó.
rm -rf 09_Dashboard/.venv-linux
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

Nếu `apt` không tìm thấy `python3.12-venv`, kiểm tra `python3 --version` rồi cài gói `python3-venv` phù hợp với interpreter. Nếu `pip install` lỗi, lưu toàn bộ output pip và Python version; không dùng `sudo pip` hoặc cài package vào system Python.

## 4. Danh mục kiểm tra Dashboard trên dữ liệu mới

**Kết quả 16/12/2026:** TV2 đã trỏ Dashboard tới export TV4 ở workspace TV2, xác nhận thư mục 3,6 MB và chạy `python -m unittest discover -s tests -v`; kết quả **11 tests, OK** trong 14,552 giây. Test chuyên biệt `test_tv4_full_export_18_partitions_on_all_six_pages` đã PASS. Ảnh giao diện sau sửa UI và thao tác tải CSV thủ công vẫn cần capture.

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

**Phân công tích hợp:** TV5 chịu trách nhiệm mã nguồn DAG và cấu hình; TV2 là người triển khai, cấu hình dịch vụ và trực tiếp chạy DAG trên máy SUN. TV3/TV4 hỗ trợ xử lý các lỗi thuộc Flume/Pig/Hive của phần mình. Mọi kết quả chỉ được nghiệm thu theo log/run ID phát sinh trên máy tích hợp, không suy ra từ lượt chạy mẫu ở máy phát triển.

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

TV2 là đầu mối chịu trách nhiệm lưu và quản lý bộ minh chứng tích hợp trên SUN (lệnh, cấu hình không chứa bí mật, run ID, log, row count, checksum, ảnh màn hình). TV3/TV4/TV5 xác nhận kết quả thuộc thành phần mình; điều này không thay đổi quyền tác giả mã nguồn hoặc nội dung chuyên môn.

Mỗi công việc chỉ chuyển sang hoàn thành khi có:
- Người chịu trách nhiệm xác nhận.
- File/log/ảnh hoặc output thật.
- Run ID hoặc phiên bản dữ liệu.
- Lệnh kiểm tra có thể chạy lại.
- Số liệu và phạm vi rõ ràng.

Không ghi hoàn thành chỉ vì mã nguồn đã merge, file đã có trên Drive hoặc unit test mock đã pass.
