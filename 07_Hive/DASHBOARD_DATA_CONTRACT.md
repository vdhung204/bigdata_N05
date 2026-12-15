# Dashboard Data Contract — TV4 → TV5 (v1.0)

Tài liệu này định nghĩa hợp đồng dữ liệu đầu ra từ Hive (TV4) bàn giao cho Streamlit Dashboard (TV5), tuân thủ [DATA_CONTRACT.md](../00_Docs/DATA_CONTRACT.md).

## 1. Quy ước chung cho TV5
- **Định dạng export chính thức**: Parquet tại đường dẫn container `/air_quality/output/dashboard/<view_name>/` trong named volume Docker `hive_air_quality`. TV5 nhận gói đã đóng (`11_Results/TV4_DASHBOARD_PM25_2020.zip`) hoặc copy output khỏi container bằng `docker cp`; TV5 **không** quét trực tiếp dữ liệu raw 45,91 GB.
- **Khóa & mã định danh**: tất cả mã (`state_code`, `county_code`, `site_num`, `parameter_code`, `poc`) đều ở dạng chuỗi (`STRING`) giữ nguyên số `0` đầu.
- **Đơn vị đo**: biểu đồ/bộ lọc xu hướng bắt buộc lọc hoặc tách theo `parameter_code` + `units_of_measure`, không cộng gộp khác đơn vị.
- **Độ phân giải AQI**: `dashboard_aqi_events` ở cấp **hạt/ngày** (`state_code + county_code`), không gắn bộ lọc theo monitor hay giả lập AQI từng trạm.

---

### Lưu ý về nơi lưu trữ hiện tại

Các đường dẫn `/air_quality/...` trong hợp đồng là đường dẫn logic bên trong container Hive. Log nghiệm thu ghi URI `file:/air_quality/...`; Compose hiện không mount NameNode/HDFS của WSL2. Vì vậy, không coi các Parquet này là HDFS export trực tiếp. Khi TV4 chuyển sang HDFS thật, cần cấu hình và kiểm thử riêng rồi mới cập nhật hợp đồng.

## 2. Đặc tả 6 View bàn giao

### 2.1 `dashboard_kpi` — Trang Tổng quan
- **Container path trong Docker volume**: `/air_quality/output/dashboard/dashboard_kpi/`
- **Trạng thái nguồn**: Đầy đủ sau khi TV3 bàn giao `curated` & `quality_summary` (các cột `total_catalog_sites`, `total_daily_aqi_rows`, `aqi_date_min/max` chạy được ngay từ JDBC).

| Cột | Kiểu | Mô tả |
|---|---|---|
| `total_catalog_sites` | `BIGINT` | Tổng số trạm trong danh mục `dim_site` |
| `active_hourly_sites` | `BIGINT` | Số trạm có bản ghi trong `fact_hourly_measurement` |
| `total_curated_hourly_rows` | `BIGINT` | Tổng số dòng hourly hợp lệ |
| `total_daily_aqi_rows` | `BIGINT` | Tổng số dòng Daily AQI by County |
| `active_parameter_count` | `BIGINT` | Số thông số trong `fact_hourly_measurement` |
| `hourly_date_min` | `DATE` | Ngày sớm nhất của dữ liệu hourly |
| `hourly_date_max` | `DATE` | Ngày muộn nhất của dữ liệu hourly |
| `aqi_date_min` | `DATE` | Ngày sớm nhất của Daily AQI |
| `aqi_date_max` | `DATE` | Ngày muộn nhất của Daily AQI |
| `total_input_rows` | `BIGINT` | Tổng số dòng đầu vào theo Pig quality summary |
| `total_valid_rows` | `BIGINT` | Tổng số dòng hợp lệ |
| `total_reject_rows` | `BIGINT` | Tổng số dòng bị loại |
| `overall_valid_rate_pct` | `DOUBLE` | Tỷ lệ hợp lệ (`%`) |

### 2.2 `dashboard_station_map` — Trang Bản đồ trạm *(Chạy được ngay)*
- **Container path trong Docker volume**: `/air_quality/output/dashboard/dashboard_station_map/`
- **Bộ lọc khuyến nghị**: `state_name`, `county_name`, `location_setting`, `land_use`, `scope_parameter_codes` (contains).

| Cột | Kiểu | Mô tả |
|---|---|---|
| `state_code` | `STRING` | Mã bang (2 chữ số) |
| `county_code` | `STRING` | Mã hạt (3 chữ số) |
| `site_num` | `STRING` | Mã trạm (`site_number` ánh xạ sang `site_num`) |
| `site_key` | `STRING` | Khóa gộp `state_code-county_code-site_num` |
| `local_site_name` | `STRING` | Tên trạm tại địa phương |
| `state_name` | `STRING` | Tên bang |
| `county_name` | `STRING` | Tên hạt |
| `city_name` | `STRING` | Tên thành phố |
| `latitude` | `DOUBLE` | Vĩ độ |
| `longitude` | `DOUBLE` | Kinh độ |
| `datum` | `STRING` | Hệ quy chiếu tọa độ (VD: `NAD83`, `WGS84`) |
| `elevation` | `DOUBLE` | Độ cao trạm |
| `land_use` | `STRING` | Mục đích sử dụng đất |
| `location_setting` | `STRING` | Bối cảnh vị trí (Urban/Suburban/Rural) |
| `site_established_date` | `DATE` | Ngày thiết lập trạm |
| `site_closed_date` | `DATE` | Ngày đóng trạm (NULL nếu còn hoạt động) |
| `scope_monitor_count` | `BIGINT` | Số monitor thuộc 6 chất phạm vi đồ án |
| `scope_parameter_codes` | `STRING` | Danh sách mã chất thuộc phạm vi, phân cách bởi dấu `,` |

### 2.3 `dashboard_trend` — Trang Xu hướng *(Chờ TV3 `curated`)*
- **Container path trong Docker volume**: `/air_quality/output/dashboard/dashboard_trend/`
- **Bộ lọc khuyến nghị**: `year`, `parameter_code`, `units_of_measure`, `state_name`, `county_name`.
- **Hỗ trợ tải CSV**: Có (theo `README.md`).

| Cột | Kiểu | Mô tả |
|---|---|---|
| `year` | `INT` | Năm (`2020..2025`) |
| `year_month` | `STRING` | Tháng định dạng `yyyy-MM` |
| `parameter_code` | `STRING` | Mã EPA (`44201`, `42401`, `42101`, `42602`, `88101`, `81102`) |
| `parameter_name` | `STRING` | Tên thông số EPA |
| `units_of_measure` | `STRING` | Đơn vị đo gốc |
| `state_code` | `STRING` | Mã bang |
| `state_name` | `STRING` | Tên bang |
| `county_code` | `STRING` | Mã hạt |
| `county_name` | `STRING` | Tên hạt |
| `active_sites` | `BIGINT` | Số trạm có mẫu trong tháng |
| `sample_count` | `BIGINT` | Tổng số mẫu đo hợp lệ |
| `mean_measurement` | `DOUBLE` | Trung bình cộng trong tháng |
| `min_measurement` | `DOUBLE` | Giá trị nhỏ nhất |
| `max_measurement` | `DOUBLE` | Giá trị lớn nhất |

> Khi TV5 cần dữ liệu chi tiết theo **giờ** (`time_local`), có thể đọc thêm bảng `agg_hourly_by_site` hoặc xuất theo bộ lọc riêng.

### 2.4 `dashboard_aqi_events` — Trang AQI và sự kiện *(Chạy được ngay)*
- **Container path trong Docker volume**: `/air_quality/output/dashboard/dashboard_aqi_events/`
- **Bộ lọc khuyến nghị**: `start_year`, `state_name`, `county_name`, `severity_band`, `duration_days`, `max_aqi`.
- **Hỗ trợ tải CSV**: Có (theo `README.md`).

| Cột | Kiểu | Mô tả |
|---|---|---|
| `event_id` | `STRING` | Mã đợt: `<state>_<county>_<start>_<end>` |
| `state_code` | `STRING` | Mã bang |
| `state_name` | `STRING` | Tên bang |
| `county_code` | `STRING` | Mã hạt |
| `county_name` | `STRING` | Tên hạt |
| `date_start` | `DATE` | Ngày bắt đầu đợt `AQI >= 101` |
| `date_end` | `DATE` | Ngày kết thúc đợt liên tiếp |
| `start_year` | `INT` | Năm bắt đầu đợt |
| `duration_days` | `INT` | Số ngày liên tiếp |
| `max_aqi` | `INT` | AQI cao nhất trong đợt (từ EPA Daily AQI) |
| `avg_aqi` | `DOUBLE` | AQI trung bình trong đợt |
| `max_category` | `STRING` | Phân loại EPA tại ngày đỉnh |
| `days_101_150` | `INT` | Số ngày trong ngưỡng nội bộ `101–150` |
| `days_151_200` | `INT` | Số ngày trong ngưỡng nội bộ `151–200` |
| `days_over_200` | `INT` | Số ngày `> 200` |
| `severity_band` | `STRING` | Phân nhóm ngưỡng nội bộ đồ án (không thay thế cảnh báo chính thức) |
| `peak_date` | `DATE` | Ngày đạt `max_aqi` |
| `peak_defining_parameter` | `STRING` | Thông số xác định AQI tại `peak_date` |
| `peak_defining_site` | `STRING` | Mã trạm xác định AQI tại `peak_date` |

### 2.5 `dashboard_data_quality` — Trang Chất lượng dữ liệu *(Chờ TV3 `quality_summary`)*
- **Container path trong Docker volume**: `/air_quality/output/dashboard/dashboard_data_quality/`
- **Bộ lọc khuyến nghị**: `year`, `parameter_code`, `file_name`.

| Cột | Kiểu | Mô tả |
|---|---|---|
| `file_name` | `STRING` | Tên file nguồn |
| `year` | `INT` | Năm dữ liệu |
| `parameter_code` | `STRING` | Mã thông số |
| `input_rows` | `BIGINT` | Tổng số dòng đầu vào |
| `valid_rows` | `BIGINT` | Số dòng hợp lệ |
| `reject_rows` | `BIGINT` | Số dòng bị loại |
| `valid_rate_pct` | `DOUBLE` | Tỷ lệ hợp lệ (`%`) |
| `duplicate_candidates` | `BIGINT` | Số bản ghi nghi trùng |
| `missing_by_column` | `STRING` | Tóm tắt thiếu dữ liệu theo cột (từ Pig) |
| `qualifier_counts` | `STRING` | Thống kê mã qualifier (từ Pig) |

### 2.6 `dashboard_pipeline_status` — Trang Trạng thái pipeline *(Chờ TV3 `logs/flume`)*
- **Container path trong Docker volume**: `/air_quality/output/dashboard/dashboard_pipeline_status/`
- **Bộ lọc khuyến nghị**: `run_id`, `component`, `status`.

| Cột | Kiểu | Mô tả |
|---|---|---|
| `event_timestamp` | `STRING` | Thời điểm ghi log (ISO-8601 UTC) |
| `run_id` | `STRING` | Mã lần chạy DAG (`AQ_RUN_ID`) |
| `job_id` | `STRING` | Mã job duy nhất |
| `component` | `STRING` | Thành phần (`hdfs`, `jdbc`, `pig`, `hive`, ...) |
| `file_name` | `STRING` | Tên file xử lý (nullable) |
| `status` | `STRING` | `SUCCESS` / `FAILED` |
| `input_rows` | `BIGINT` | Số dòng vào (nullable) |
| `output_rows` | `BIGINT` | Số dòng ra (nullable) |
| `reject_rows` | `BIGINT` | Số dòng bị loại (nullable) |
| `message` | `STRING` | Thông điệp chi tiết |

## 3. Export bổ sung để hoàn thiện sáu trang

[09_dashboard_details.hql](queries/09_dashboard_details.hql) chạy sau khi đã nạp `fact_hourly_measurement` và `fact_daily_summary`.

- `dashboard_trend_detail` tại `/air_quality/output/dashboard/dashboard_trend_detail/` chia theo `granularity/year/parameter_code/state_code`. Bên trong mỗi phân vùng, một dòng là một hạt trong một kỳ giờ, ngày hoặc năm theo giờ địa phương. Các cột vật lý gồm `period_start`, `county_code`, `county_name`, `parameter_name`, `units_of_measure`, `sample_count`, `mean_measurement`, `min_measurement`, `max_measurement`. Dashboard phục hồi bốn cột phân vùng từ đường dẫn. `dashboard_trend` tiếp tục phục vụ thống kê tháng. Mỗi phép tổng hợp giữ riêng mã thông số và đơn vị.
- `dashboard_aqi_daily` tại `/air_quality/output/dashboard/dashboard_aqi_daily/` chia theo `year`. Một dòng là một hạt/ngày, gồm `state_code`, `state_name`, `county_name`, `county_code`, `aqi_date`, `aqi`, `category`, `defining_parameter`, `defining_site`, `number_of_sites_reporting`. Dashboard chỉ đọc năm được chọn rồi lọc bang và hạt. Trang AQI giữ `dashboard_aqi_events` cho các đợt.
