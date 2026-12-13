# Dashboard quan trắc không khí EPA AQS

Dashboard đọc sáu export tổng hợp của Hive. File chưa có sẽ hiện trạng thái chờ dữ liệu. Xu hướng giữ riêng thông số, đơn vị và múi giờ. AQI theo hạt/ngày và các đợt AQI giữ phạm vi cấp hạt.

## Chạy tại máy cá nhân

Windows PowerShell, từ gốc repo:

```powershell
python -m venv 09_Dashboard/.venv
cd 09_Dashboard
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt
# Có thể bỏ qua biến này khi xem khung giao diện.
$env:AQ_DASHBOARD_DATA_DIR = 'F:\du_lieu\export_tv4'
.\.venv\Scripts\python.exe -m streamlit run app.py
```

Ubuntu/WSL, từ gốc repo:

```bash
cd 09_Dashboard
python3.11 -m venv .venv-linux
source .venv-linux/bin/activate
python -m pip install -r requirements-lock.txt
# Có thể bỏ qua biến này khi xem khung giao diện.
export AQ_DASHBOARD_DATA_DIR="$HOME/air_quality_data/dashboard/thu-muc-run"
python -m streamlit run app.py
```

Mặc định ứng dụng đọc `09_Dashboard/data/`. Khi dùng kết quả Airflow, lấy đường dẫn chính xác trong log task `export_dashboard`. Dùng thư mục của cùng một lượt chạy cho tất cả các view.

## Giao diện export cần xác nhận với TV4

Mỗi view dùng một file CSV UTF-8 có header hoặc Parquet. Đặt tên file bằng tên view, ví dụ `dashboard_trend.csv`. Ghi các mã địa lý, mã thông số và POC dạng chuỗi để giữ số 0 đầu. Nếu chỉ khác tên cột, có thể đặt `AQ_DASHBOARD_SCHEMA_FILE` trỏ đến JSON ánh xạ tên cột nguồn sang tên cột dưới đây, theo [file mẫu](schema.example.json). Schema này là đề xuất phía TV5, chờ đối chiếu export thực tế. [Hợp đồng dữ liệu](../00_Docs/DATA_CONTRACT.md)

| View | Cột ứng dụng sử dụng |
|---|---|
| `dashboard_kpi` | KPI tùy dữ liệu gồm `station_count`, `record_count`, `parameter_count`, `valid_pct` (0–100), `date_start`, `date_end`. Nếu có nhiều dòng KPI, trang hiển thị bảng theo phạm vi đã lọc. Xu hướng tháng lấy từ `dashboard_trend`. |
| `dashboard_station_map` | Bắt buộc `state_code`, `county_code`, `site_num`, `latitude`, `longitude`. Có thể thêm `local_site_name`, `scope`. Dùng hệ tọa độ WGS84. |
| `dashboard_trend` | Bắt buộc `period_start` (ISO 8601, dùng giờ của `timezone`), `granularity` (`hour`, `day`, `month`, `year`), `timezone`, `parameter_code`, `units_of_measure`, `min`, `mean`, `max`, `count`. Có thể thêm `scope`, `year`, mã bang/hạt/trạm, `poc`. Mỗi dòng là một kỳ của một chuỗi ở độ phân giải đã nêu. |
| `dashboard_aqi_events` | Bắt buộc `state_code` và `county_code`. Dữ liệu ngày có `aqi_date`, `aqi`. Dữ liệu đợt có `date_start`, `date_end`, `duration_days`, `max_aqi`. Có thể thêm `scope`, `year`, `category`, `number_of_sites_reporting`, `defining_site`, ngưỡng hoặc quy tắc. Ngày dùng `YYYY-MM-DD`. |
| `dashboard_data_quality` | Bảng có phạm vi `scope`, `year`, `parameter_code` nếu có. Bàn giao số missing, qualifier, reject và duplicate candidates theo từng phạm vi, có thể kèm cột `metric` để lọc chỉ tiêu. |
| `dashboard_pipeline_status` | Bắt buộc `run_id`, `task_id`, `status`, `timestamp` (ISO 8601 kèm múi giờ). Có thể thêm `scope`, `duration_seconds`, `log_excerpt` đã rà soát bí mật. Lượt mới nhất xét theo timestamp trong export. |

Xu hướng và AQI cho tải CSV đúng các hàng đã lọc. Trang pipeline hiển thị ảnh chụp trạng thái tại thời điểm xuất dữ liệu. Khi theo dõi run đang chạy, xem Grid và task log trong Airflow.

## Kiểm thử

```text
python -m unittest discover -s tests -v
```

Lệnh trên dùng môi trường Python của Dashboard. Các kiểm thử dùng thư mục tạm để kiểm tra sáu trang, bộ lọc hạt, giữ số 0 đầu, đọc CSV/Parquet và nút tải. Khi có export thật, chạy lại sáu trang với thư mục export và đối chiếu số liệu với truy vấn gốc của TV4.
