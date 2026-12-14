# Dashboard quan trắc không khí EPA AQS

Dashboard đọc sáu export tổng hợp của Hive. File chưa có sẽ hiện trạng thái chờ dữ liệu. Xu hướng giữ riêng thông số, đơn vị và múi giờ. AQI theo hạt/ngày và các đợt AQI giữ phạm vi cấp hạt.

## Chạy tại máy cá nhân

Windows PowerShell, từ gốc repo:

```powershell
python -m venv 09_Dashboard/.venv
python -m zipfile -e 11_Results/TV4_DASHBOARD_PM25_2020.zip 09_Dashboard/data/tv4_pm25_2020
cd 09_Dashboard
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt
$env:AQ_DASHBOARD_DATA_DIR = (Resolve-Path data/tv4_pm25_2020).Path
.\.venv\Scripts\python.exe -m streamlit run app.py
```

Ubuntu/WSL, từ gốc repo:

```bash
python3 -m zipfile -e 11_Results/TV4_DASHBOARD_PM25_2020.zip 09_Dashboard/data/tv4_pm25_2020
cd 09_Dashboard
python3.11 -m venv .venv-linux
source .venv-linux/bin/activate
python -m pip install -r requirements-lock.txt
export AQ_DASHBOARD_DATA_DIR="$PWD/data/tv4_pm25_2020"
python -m streamlit run app.py
```

Mặc định ứng dụng đọc `09_Dashboard/data/`. Khi dùng kết quả Airflow, lấy đường dẫn chính xác trong log task `export_dashboard`. Dùng thư mục của cùng một lượt chạy cho tất cả các view.

## Giao diện export

Dashboard đọc các thư mục Parquet do Hive xuất, gồm cả tệp phần không có đuôi, và hỗ trợ tệp đơn `<view>.csv` hoặc `<view>.parquet` cho các view cơ bản. Dùng một nguồn cho mỗi view trong một thư mục export. Giữ mã địa lý, mã thông số và POC dạng chuỗi để bảo toàn số 0 đầu. Có thể đặt `AQ_DASHBOARD_SCHEMA_FILE` để ánh xạ tên cột theo [file mẫu](schema.example.json). [Hợp đồng TV4](../07_Hive/DASHBOARD_DATA_CONTRACT.md)

| View | Cột ứng dụng sử dụng |
|---|---|
| `dashboard_kpi` | KPI Hive gồm `active_hourly_sites`, `total_curated_hourly_rows`, `active_parameter_count`, `overall_valid_rate_pct` và khoảng ngày riêng cho Hourly và Daily AQI. Xu hướng tháng lấy từ `dashboard_trend`. |
| `dashboard_station_map` | Bắt buộc `state_code`, `county_code`, `site_num`, `latitude`, `longitude`. Có thể thêm `local_site_name`, `scope`. Dùng hệ tọa độ WGS84. |
| `dashboard_trend` | Hive dùng `year_month`, `parameter_code`, `units_of_measure`, `sample_count` và `min_measurement`, `mean_measurement`, `max_measurement`. Mỗi dòng là một hạt/tháng theo ngày địa phương. Biểu đồ tổng hợp các hạt đã lọc theo số mẫu. Tệp đơn kiểu cũ vẫn dùng `period_start`, `granularity`, `timezone` và `min`, `mean`, `max`, `count`. |
| `dashboard_aqi_events` | Bắt buộc `state_code` và `county_code`. Dữ liệu ngày có `aqi_date`, `aqi`. Dữ liệu đợt có `date_start`, `date_end`, `duration_days`, `max_aqi`. Có thể thêm `scope`, `year`, `category`, `number_of_sites_reporting`, `defining_site`, ngưỡng hoặc quy tắc. Ngày dùng `YYYY-MM-DD`. |
| `dashboard_data_quality` | Bảng có phạm vi `scope`, `year`, `parameter_code` nếu có. Bàn giao số missing, qualifier, reject và duplicate candidates theo từng phạm vi, có thể kèm cột `metric` để lọc chỉ tiêu. |
| `dashboard_pipeline_status` | Hive dùng `event_timestamp`, `run_id`, `job_id`, `component`, `status` và `message`. Tệp đơn kiểu cũ vẫn dùng `timestamp`, `run_id`, `task_id`, `status` và có thể chứa `log_excerpt`. |

Xu hướng và AQI cho tải CSV đúng các hàng đã lọc. Trang pipeline hiển thị ảnh chụp trạng thái tại thời điểm xuất dữ liệu. Khi theo dõi run đang chạy, xem Grid và task log trong Airflow.

Hai thư mục bổ sung được mở sau khi có export mới. `dashboard_trend_detail/granularity=.../year=.../parameter_code=.../state_code=.../` hỗ trợ giờ, ngày và năm. Chọn năm, thông số và bang để chỉ đọc phân vùng tương ứng. Chế độ tháng vẫn dùng `dashboard_trend`. `dashboard_aqi_daily/year=.../` phục vụ chế độ AQI theo ngày, gồm cả ngày ngoài các đợt AQI.

## Theo dõi Airflow

Đặt `AQ_AIRFLOW_URL` là URL gốc của Airflow 3.4 và `AQ_AIRFLOW_TOKEN` là token có quyền đọc DAG run và task instance. Cấu hình hai biến trong môi trường tiến trình Streamlit. Khi mở trang Trạng thái pipeline, ứng dụng đọc lượt gần nhất của `epa_air_quality_pipeline` qua Airflow REST API v2 và hiển thị trạng thái, thời gian và số lần thử. Nút mở log dẫn đến Airflow, nơi người xem đăng nhập theo quyền được cấp. Sự kiện đã xuất từ Hive vẫn xuất hiện bên dưới. [Airflow REST API](https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html)

## Kiểm thử

```text
python -m unittest discover -s tests -v
```

Lệnh trên kiểm tra dữ liệu mô phỏng và sáu trang với gói thật do TV4 cung cấp. Xem [kết quả và ảnh màn hình](../10_Evidence/TV5/README.md).
