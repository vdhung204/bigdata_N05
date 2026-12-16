# Dashboard quan trắc không khí EPA AQS — TV5

Dashboard Streamlit đọc các Parquet/CSV export từ Hive. Sáu trang: Tổng quan, Bản đồ trạm, Xu hướng, AQI và sự kiện, Chất lượng dữ liệu, Trạng thái pipeline. Xu hướng giữ riêng thông số, đơn vị và múi giờ; AQI giữ grain hạt/ngày.

## 1. Export TV4 hiện hành

Run TV4: 20261215T162455Z. Phạm vi: 18 partition, sáu mã EPA, ba năm 2023–2025.

Thư mục export trên host TV2:
11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z/

Sáu view cốt lõi:
- dashboard_kpi
- dashboard_station_map
- dashboard_trend
- dashboard_aqi_events
- dashboard_data_quality
- dashboard_pipeline_status

Export có 14 part files, trong đó station map có chín part. Dung lượng khoảng 3,6 MB; checksum 28/28 mục đạt. Xem [TV4 handoff](../11_Results/tv4_full_handoff/20261215T162455Z/README.md).

**Hai view mở rộng chưa có trong gói này:** dashboard_trend_detail và dashboard_aqi_daily. Publisher đã được đồng bộ: sáu view cốt lõi là bắt buộc; dashboard_trend_detail và dashboard_aqi_daily là optional. Nếu optional được cung cấp, publisher vẫn kiểm tra dữ liệu không rỗng. Publisher hỗ trợ AQ_DASHBOARD_SOURCE_DIR để copy từ thư mục host đã xác minh; nếu không đặt biến này, chế độ HDFS là mặc định.

Nếu TV5 chạy trên máy khác, chuyển đủ sáu thư mục Parquet qua kênh chia sẻ đã thống nhất, sau đó kiểm tra checksum. Không giả định máy TV5 đọc trực tiếp Docker named volume hay HDFS.

## 2. Cài đặt trên Ubuntu/WSL2

Lỗi Python 3.12.3 thiếu pandas chỉ có nghĩa là môi trường Python đang dùng chưa cài dependencies. Lần tạo venv trên máy SUN tiếp tục thất bại vì Ubuntu thiếu `ensurepip`; cần cài gói hệ thống `python3.12-venv` trước. Không dùng `sudo pip` và không cài package vào Python hệ thống. TV2 là người dựng môi trường và chạy Dashboard trên SUN; TV5 hỗ trợ code/kiểm thử. Từ gốc repo:

~~~bash
sudo apt update
sudo apt install -y python3.12-venv
# Chỉ xóa thư mục venv tạo dở bởi lần tạo trước thất bại.
rm -rf 09_Dashboard/.venv-linux
python3 -m venv 09_Dashboard/.venv-linux
source 09_Dashboard/.venv-linux/bin/activate
python -m pip install --upgrade pip
python -m pip install -r 09_Dashboard/requirements-lock.txt
python -m pip check
python -c "import pandas, pyarrow, streamlit, plotly; print('DASHBOARD_DEPS_OK')"
~~~

Chạy kiểm thử với export TV4 mới:

~~~bash
export AQ_DASHBOARD_DATA_DIR="$PWD/11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z"
export AQ_DASHBOARD_FULL_EXPORT_DIR="$AQ_DASHBOARD_DATA_DIR"
cd 09_Dashboard
python -m unittest discover -s tests -v
~~~

Chạy ứng dụng:

~~~bash
python -m streamlit run app.py
~~~

Nếu chạy trên máy khác, đặt AQ_DASHBOARD_DATA_DIR thành đường dẫn local chứa sáu thư mục view đã chuyển và xác minh checksum.

## 3. Cài đặt trên Windows PowerShell

Từ gốc repo:

~~~powershell
python -m venv 09_Dashboard/.venv
.\09_Dashboard\.venv\Scripts\python.exe -m pip install --upgrade pip
.\09_Dashboard\.venv\Scripts\python.exe -m pip install -r 09_Dashboard/requirements-lock.txt
.\09_Dashboard\.venv\Scripts\python.exe -m pip check
$env:AQ_DASHBOARD_DATA_DIR = (Resolve-Path "11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z").Path
cd 09_Dashboard
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m streamlit run app.py
~~~

## 4. Cách đọc export

Dashboard đọc thư mục Parquet nhiều part, kể cả part file không có đuôi, và hỗ trợ tệp đơn CSV/Parquet cho các view tương ứng. Chỉ dùng một định dạng nguồn cho mỗi view trong một thư mục. Giữ mã địa lý, mã thông số và POC dạng chuỗi để bảo toàn số 0 đầu.

Có thể đặt AQ_DASHBOARD_SCHEMA_FILE để ánh xạ tên cột theo [schema.example.json](schema.example.json). [Hợp đồng TV4](../07_Hive/DASHBOARD_DATA_CONTRACT.md).

| View | Trường/cách dùng chính |
|---|---|
| dashboard_kpi | KPI tổng hợp, số trạm, số dòng Hourly, số thông số, tỷ lệ hợp lệ và khoảng ngày Hourly/Daily AQI |
| dashboard_station_map | Bắt buộc state_code, county_code, site_num, latitude, longitude; hỗ trợ nhiều part files |
| dashboard_trend | year_month, parameter_code, units_of_measure, sample_count, min/mean/max; không gộp khác đơn vị |
| dashboard_aqi_events | Sự kiện theo hạt: state_code, county_code, date_start, date_end, duration_days, max_aqi |
| dashboard_data_quality | File/năm/mã thông số, input/valid/reject, missing, qualifier, duplicate candidates |
| dashboard_pipeline_status | event_timestamp, run_id, job_id, component, status, message; là snapshot tại lúc export |

Xu hướng và AQI hỗ trợ tải CSV theo bộ lọc hiện tại. Trang Pipeline hiển thị snapshot trạng thái đã export; khi theo dõi DAG đang chạy phải xem Grid và task log Airflow.

## 5. Theo dõi Airflow

Đặt AQ_AIRFLOW_URL là URL gốc Airflow 3.4 và AQ_AIRFLOW_TOKEN là token có quyền đọc DAG run/task instance. Với hostname từ xa phải dùng HTTPS; HTTP chỉ được phép cho loopback/local development. Không ghi token vào Git hoặc log.

DAG hiện có 10 task và chỉ hỗ trợ sample/sample_pm. Không ghi Dashboard đã nhận dữ liệu từ Airflow full 18 partition khi chưa có DAG run và export tương ứng.

## 6. Kiểm thử nghiệm thu export 18 partition

TV5 cần lưu bằng chứng mới dưới 10_Evidence/TV5, tối thiểu:
1. Python version, pip check và import probe.
2. Row count/schema của sáu view.
3. Xác nhận đọc đủ chín part files station map.
4. Ảnh sáu trang Dashboard.
5. Filter test, đặc biệt mã địa lý có số 0 đầu và filter parameter/units.
6. CSV download và số dòng sau khi đọc lại.
7. Các view mở rộng nếu được bổ sung; nếu chưa có, ghi optional/not supplied.
8. Run ID TV4 và checksum của đúng export.

Ảnh cũ trong dashboard_tv4_pm25_2020 là minh chứng mẫu PM2.5 2020 ngày 13/12; không dùng ảnh đó làm bằng chứng Dashboard đã nghiệm thu export 18 partition mới. Test test_tv4_full_export_18_partitions_on_all_six_pages chỉ chạy khi đặt AQ_DASHBOARD_FULL_EXPORT_DIR; test đối chiếu 18 quality rows, 89.363.969 input/valid rows, 14.326 AQI events và render cả sáu trang.


## 7. Cập nhật giao diện 16/12/2026

- Bộ lọc thông số hỗ trợ tên dễ đọc cho đủ sáu mã EPA (42101, 42401, 42602, 44201, 81102, 88101); giá trị mã gốc không bị thay đổi trong dữ liệu hoặc CSV.
- Bản đồ có thể lọc các trạm có monitor thuộc sáu thông số. Chỉ tiêu monitor không được diễn giải thành số trạm có bản ghi Hourly.
- Trang AQI thông báo rõ khi gói export chưa có `dashboard_aqi_daily`. Các nhóm mức độ sự kiện được ghi rõ là ngưỡng phân tích nội bộ, không thay thế phân loại/cảnh báo chính thức của EPA.
- Trang Chất lượng dữ liệu hiển thị tổng đầu vào, hợp lệ, bị loại và tỷ lệ hợp lệ theo bộ lọc hiện tại; phần thiếu dữ liệu/qualifier dài được chuyển vào vùng chi tiết thu gọn để giảm cuộn ngang.
- Bộ lọc nhiều lựa chọn dùng placeholder tiếng Việt “Tất cả”.
- Trạng thái Airflow phân biệt rõ kết nối trực tiếp (DAG Run/Task Instance) với snapshot sự kiện đã export từ Hive.

**Giới hạn nghiệm thu:** nhánh giao diện không tự tạo dữ liệu AQI theo ngày và không tự cấu hình Airflow. Hai phần này cần export `dashboard_aqi_daily` từ TV4 và URL/token Airflow hợp lệ từ môi trường triển khai.
