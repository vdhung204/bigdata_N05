# TV5 — Evidence và trạng thái tích hợp

> **Cập nhật hiện hành 16/12/2026 sau kiểm thử 07:29.** TV5 chịu trách nhiệm phát triển mã nguồn Airflow/Dashboard. TV2 là đầu mối triển khai, cấu hình và trực tiếp chạy tích hợp trên máy SUN; TV5 phối hợp sửa code và xác nhận kết quả. Dashboard đã đạt 11/11 tests trên export TV4 18 partition; PR #10 sửa UI đã merge main. Ảnh Dashboard cũ ngày 13/12 vẫn là mẫu PM2.5 2020; ảnh sau sửa UI và thao tác CSV thủ công còn cần capture. Các phần bên dưới ghi lại các bài kiểm tra lịch sử ngày 09–13/12 và được giữ để truy vết.

## Trạng thái mới nhất

- Mã Airflow DAG 10 task, preflight và P1 hardening đã được tích hợp vào main.
- DAG hiện chỉ hỗ trợ sample và sample_pm; chưa hỗ trợ full 18 partition.
- Dashboard Streamlit có sáu trang, hỗ trợ đọc Parquet multipart.
- TV4 đã bàn giao export mới cho 18 partition, run ID 20261215T162455Z, tại 11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z.
- Export mới có sáu view cốt lõi, 14 part files và checksum 28/28 mục đạt.
- Trên SUN ngày 16/12: cài `python3.12-venv`, tạo lại venv, `pip check` sạch và import probe in `DASHBOARD_DEPS_OK`. Kết quả kiểm thử mới nhất với export TV4 18 partition là **11/11 tests PASS trong 14.552 giây**, bao gồm `test_tv4_full_export_18_partitions_on_all_six_pages`; chi tiết tại [TV2 Dashboard integration evidence](../TV2/dashboard_tv5_integration_20261216.md).
- Kết quả 9 test/12.472 giây trong phần lịch sử bên dưới là lượt chạy trước, dùng fixture và gói PM2.5 2020; không phải kết quả nghiệm thu export 18 partition.
- Chưa có DAG run full end-to-end bằng HDFS, MySQL, Flume, Pig và Hive thật.
- Chưa có ca retry Flume agent thật; các ca JSONL/mock trước đây chỉ là kiểm thử mã.
- Publisher đã sửa theo contract sáu view cốt lõi bắt buộc + hai view mở rộng optional; hỗ trợ AQ_DASHBOARD_SOURCE_DIR để copy từ thư mục host. Có unit tests kiểm tra bundle sáu view và optional.
- Hive TV4 đang dùng Docker named volume, URI file:/air_quality; chưa chứng minh publisher có thể lấy Parquet qua HDFS.

## Việc cần capture tiếp theo

1. TV2 chạy test tích hợp test_tv4_full_export_18_partitions_on_all_six_pages với AQ_DASHBOARD_FULL_EXPORT_DIR trỏ tới export 20261215T162455Z.
2. TV2/TV5 chụp sáu trang Dashboard trên export 18 partition; kiểm tra filter và tải CSV, đọc lại file tải.
3. TV2 xác nhận publisher local source bằng AQ_DASHBOARD_SOURCE_DIR; lưu log công bố và checksum.
4. TV2/TV5 chạy Airflow sample/sample_pm với dịch vụ thật; lưu Graph/Grid, preflight, task logs và run ID.
5. TV2 chạy ca retry Flume thật và lưu log HDFS đúng run ID; TV3/TV5 hỗ trợ.
6. TV2 ghi thời gian chạy, lỗi, xử lý và giới hạn; các thành viên xác nhận phần chuyên môn.

# TV5 — Kiểm tra môi trường phát triển 09/12/2026

Các kết quả dưới đây ghi nhận kiểm tra trên nhánh `feature/tv5-airflow-dashboard`, trong Windows và Ubuntu WSL2. Tệp đầu vào tạm của các bài kiểm thử chỉ phục vụ kiểm tra mã.

| Kiểm tra | Kết quả |
|---|---|
| Airflow 3.4.0, Python 3.11.18, standard provider 1.21.0 trên WSL2 | `airflow dags list --local` nạp DAG `epa_air_quality_pipeline`. `airflow dags list-import-errors --local -o json` trả `[]`. Kiểm tra mã DAG xác nhận 9 task và 8 dependency theo thứ tự. |
| `airflow tasks test epa_air_quality_pipeline validate_input 2026-12-09T00:00:00Z` | Task thực thi BashOperator, in `Manifest: 9 verified entries for sample`, mã thoát `0`, trạng thái `success`. |
| `AQ_SCOPE=full bash 08_Airflow/scripts/run_step.sh validate_input` | In `Manifest: 44 verified entries for full`. Đây là kiểm tra manifest; mức xác minh ZIP/HDFS nằm ở ingestion. |
| Kiểm tra bộ đọc log bằng JSONL tạm | Từ chối log của run cũ và chấp nhận đủ 10 job thành công của run được kiểm tra trong phạm vi mẫu. |
| Kiểm tra công bố export với adapter tạm | Từ chối bộ thiếu tệp, công bố bộ đủ 6 tệp và dùng lại thư mục khi gọi lại cùng run. |
| Streamlit 1.68.0 trên Python 3.11 Windows và WSL2 | Ba kiểm thử tự động đạt trên cả hai môi trường. Đã kiểm tra sáu trang với dữ liệu tạm, CSV/Parquet, mã có số 0 đầu, lọc theo hạt và nút tải Xu hướng/AQI. |
| Preview Dashboard cục bộ trên Windows | Streamlit khởi động tại `127.0.0.1:8501`; endpoint sức khỏe trả `ok`. |

## Dashboard với dữ liệu Hive thật ngày 13/12/2026

Đã chạy bốn ca kiểm thử tự động và mở sáu trang trong Chrome. Bộ Parquet lấy từ gói TV4. Kiểm thử bộ lọc xác nhận mã bang `01` vẫn giữ số 0 và bộ lọc AQI theo năm chỉ trả các đợt bắt đầu năm 2025. Tải cả hai CSV trong Chrome, đọc lại nội dung và khớp 5.484 dòng xu hướng, 7.528.605 mẫu đo và 14.326 đợt AQI ở bộ lọc mặc định.

| Trang | Kết quả trên bộ export TV4 |
|---|---|
| [Tổng quan](dashboard_tv4_pm25_2020/01_tong_quan.png) | 673 trạm có dữ liệu hourly, 7.528.605 dòng hourly hợp lệ. |
| [Bản đồ trạm](dashboard_tv4_pm25_2020/02_ban_do_tram.png) | 20.987 vị trí, đọc đủ chín phần Parquet. |
| [Xu hướng](dashboard_tv4_pm25_2020/03_xu_huong.png) | 5.484 dòng cấp hạt/tháng của mẫu PM2.5 2020. |
| [AQI và sự kiện](dashboard_tv4_pm25_2020/04_aqi_va_su_kien.png) | 14.326 đợt AQI từ dữ liệu ngày giai đoạn 2020–2025. |
| [Chất lượng dữ liệu](dashboard_tv4_pm25_2020/05_chat_luong_du_lieu.png) | 7.528.605 dòng đầu vào, 0 reject. |
| [Trạng thái pipeline](dashboard_tv4_pm25_2020/06_trang_thai_pipeline.png) | Một sự kiện Pig thành công của lượt bàn giao TV3. |

## Kiểm tra kết nối các tác vụ Airflow ngày 13/12/2026

- Airflow 3.4.0 nạp DAG có 9 tác vụ và 8 quan hệ tuần tự. Danh sách lỗi import trống. Kiểm tra manifest đọc được 9 mục mẫu và 44 mục full.
- Trên WSL2, chạy wrapper với HDFS/Beeline mô phỏng. Kiểm tra công bố Pig đọc được cấu trúc run trực tiếp. Bước Flume từ chối log lượt cũ, từ chối bộ thiếu log Pig và chấp nhận đủ 11 job đúng lượt. Bước Hive gọi mỗi lệnh SQL đúng một lần và truyền run ID vào truy vấn xác minh.
- Thử công bố export bằng bộ Parquet thật của TV4 qua lệnh HDFS mô phỏng. Bộ thiếu một view bị từ chối. Bộ đủ sáu thư mục được công bố, gồm chín phần của bản đồ trạm. Gọi lại với cùng run ID dùng lại bộ đã công bố.
- Kiểm thử retry bằng `airflow dags test` trên Airflow thật, chỉ thực thi `validate_input` và `verify_flume_logs`. Cổng HDFS trong bài kiểm thử dùng JSONL mô phỏng. Lúc 18:15:34 (UTC+7), lượt đầu bị từ chối và task chuyển `up_for_retry`. Lúc 18:16:34, lần hai nhận đủ 11 job với đúng run ID và hoàn tất. Bảy tác vụ phụ thuộc dịch vụ thật được đánh dấu thành công sẵn trong bài kiểm thử.
- Máy WSL2 kiểm tra chưa có Java/Hadoop, MySQL, Flume, Pig và Beeline trên PATH. Các cổng HDFS, MySQL và HiveServer2 mặc định ở localhost đều đóng. Cần máy tích hợp đã cấu hình để thực thi các công đoạn với dịch vụ thật.

## Bổ sung sau tích hợp Airflow

- Log và Graph/Grid của DAG chạy với HDFS, JDBC, Flume, Pig và Hive.
- Ca retry với Flume thật trên máy demo.
- Thời gian xử lý và kết quả kiểm chứng theo phạm vi sample/full.

## Kiểm tra các tính năng bổ sung ngày 13/12/2026

- Đã đối chiếu kích thước và SHA-256 của hai ZIP Hourly PM2.5/PM10 năm 2020 và sáu ZIP Daily AQI với manifest TV1. Trên Hive 4.0.1 Docker, kiểm tra độc lập các mẫu hourly Alabama. Tổng số mẫu ở từng độ phân giải giờ, ngày và năm khớp 15.845 cho PM2.5 và 34.747 cho PM10.
- Export Daily AQI có 1.955.380 bản ghi từ 01/01/2020 đến 31/12/2025. Phân vùng theo năm giữ được ngày AQI thấp nằm ngoài các đợt.
- Trên Chrome, tải bốn CSV PM10 Alabama ở độ phân giải tháng, giờ, ngày và năm, lần lượt có 12, 8.784, 366 và 1 dòng. Mỗi CSV khớp tổng 34.747 mẫu. Đã tải lại 4.334 dòng Daily AQI Alabama năm 2020. [Xu hướng PM10 theo giờ](dashboard_hive_details/pm10_gio_alabama.png) · [AQI theo ngày](dashboard_hive_details/aqi_theo_ngay.png)
- Dashboard đã qua bảy ca kiểm thử tự động, gồm gói TV4 cũ, bản ghi PM10 theo phân vùng, Daily AQI và trạng thái task Airflow. Kiểm thử với Airflow API thật trên môi trường tạm đọc được một lượt chạy thử và chín task instance. Lượt này thực thi `validate_input` và đánh dấu sẵn các tác vụ còn lại để kiểm tra kết nối API.
- Đã kiểm tra `sample_pm` nhận 10 mục nguồn và điều kiện Flume cần 13 job thành công đúng lượt. Máy Hive độc lập dùng dữ liệu EPA đã xác minh để thử xuất bảng. Lượt chạy HDFS → JDBC → Pig → Hive do Airflow điều phối vẫn chờ máy tích hợp.


## P1 hardening sau đợt kiểm tra ban đầu

Chi tiết các thay đổi mã nguồn và điều kiện nghiệm thu còn chờ: [P1_HARDENING_STATUS.md](P1_HARDENING_STATUS.md).

Nhánh `feature/tv5-p1-hardening` bổ sung các thay đổi mã nguồn sau:

- Thêm task `preflight` trước ingestion để kiểm tra executable, HDFS, MySQL reader và số dòng ba bảng, Connector/J, truy vấn HiveServer2, thư mục spool và tiến trình Flume agent.
- Sửa xác minh raw của phạm vi `sample_pm`: kiểm tra cả PM2.5 và PM10; kích thước CSV PM10 được lấy từ ZIP nguồn đã tải, không tự đặt một con số cố định.
- Dashboard chỉ cho phép HTTP khi Airflow chạy trên loopback (`localhost`, `127.0.0.1`, `::1`); URL Airflow từ xa phải dùng HTTPS vì request chứa Bearer token.
- Thêm kiểm thử tự động cho các điều kiện preflight và chính sách URL Airflow.

Các mục trên là thay đổi mã nguồn và kiểm thử tự động, không phải bằng chứng pipeline đã chạy với dịch vụ thật. Chưa có xác nhận Flume agent thật trên máy tích hợp, chưa thực hiện ca retry Flume thật và chưa có log DAG chạy toàn tuyến. Phạm vi DAG vẫn là `sample`/`sample_pm`; `full` mới chỉ có kiểm tra manifest/raw TV2, không được xem là nghiệm thu full end-to-end. Giữ nguyên các mục này trong danh sách chờ cho đến khi có log và ảnh Graph/Grid thật.


## Kiểm tra môi trường Dashboard trên SUN — 16/12/2026

Nhật ký máy tích hợp ghi nhận:
- Python 3.12.3; đã cài gói hệ thống python3.12-venv và tạo venv riêng tại 09_Dashboard/.venv-linux.
- Cài requirements-lock.txt thành công; pip check trả "No broken requirements found".
- Import probe trả DASHBOARD_DEPS_OK.
- Kết quả lịch sử trước khi bật `AQ_DASHBOARD_FULL_EXPORT_DIR`: Ran 9 tests in 12.472s — OK. Kết quả này chỉ phản ánh fixture/gói PM2.5 2020 và đã được bổ sung bằng lượt kiểm thử 18 partition ngày 16/12.

**Giới hạn của lượt kiểm tra lịch sử:** biến AQ_DASHBOARD_DATA_DIR đã trỏ tới thư mục export 18 partition, nhưng setUp của các test cũ thay biến này bằng thư mục fixture; test_tv4_export_on_all_six_pages còn giải nén gói PM2.5 2020 cũ. Do đó, kết quả 9 test cũ không chứng minh export 18 partition đã được đọc. Giới hạn này đã được khắc phục ở lượt chạy ngày 16/12 bằng cách đặt cả AQ_DASHBOARD_DATA_DIR và AQ_DASHBOARD_FULL_EXPORT_DIR tới export TV4; bài test chuyên biệt đã PASS trong bộ 11/11 test.


## Cập nhật nghiệm thu export TV4 18 partition — 16/12/2026

TV2 đã trực tiếp chạy Dashboard trên SUN với export TV4 thực tế. Kết quả: **11/11 tests PASS trong 14.552 giây**, bao gồm `test_tv4_full_export_18_partitions_on_all_six_pages`. Bộ kiểm thử đối chiếu 18 quality rows, 89.363.969 input/valid rows, 14.326 AQI events và chạy luồng hiển thị của cả sáu trang. Chi tiết lệnh và môi trường nằm tại [TV2 Dashboard integration evidence](../TV2/dashboard_tv5_integration_20261216.md).

PR #10 sửa giao diện đã merge vào main (commit `aefa03c5efc289f3a9f3c78d42f42159bec9124a`). Các thay đổi không biến mã EPA thành nhãn dữ liệu mới; mã gốc vẫn được giữ. Cần capture ảnh sáu trang sau khi cập nhật và kiểm tra CSV thủ công trước khi phát hành báo cáo.

Airflow live E2E và retry Flume bằng agent thật vẫn chưa nghiệm thu. Không dùng kết quả 11/11 Dashboard để kết luận Airflow đã điều phối pipeline.
