# Data contract N05 — v1.0 đề xuất, 09/12/2026

Nguồn chuẩn: `01_Dataset/manifest/manifest_hourly.csv` và `manifest_supplementary.csv` do TV1 sở hữu; `README_dataset.md`, `01_Dataset/data_dictionary/data_dictionary.xlsx`. Không ghi đè hoặc tạo manifest nguồn thứ hai. Phạm vi 2020–2025, 36 ZIP hourly (1.397.053.515 byte nén), 8 ZIP bổ trợ. Các quy ước downstream dưới đây cần TV3–TV5 xác nhận trước khi chạy full. Quyết định JDBC thay Sqoop và Airflow thay Oozie phải được giảng viên chấp nhận nếu đề bài bắt buộc các công cụ đó.

## Đầu ra TV2 đã chạy thực tế

| Dataset | HDFS path | Schema / số dòng |
|---|---|---|
| Hourly raw | `/air_quality/raw/hourly/year=YYYY/parameter_code=XXXXX/hourly_XXXXX_YYYY.csv` | 24 cột EPA; 36 file, 45.905.751.710 byte |
| Site raw | `/air_quality/metadata/aqs_sites.csv` | 28 cột; 20.994 dòng |
| Monitor raw | `/air_quality/metadata/aqs_monitors.csv` | 32 cột; 370.090 dòng |
| Daily AQI raw | `/air_quality/raw/daily_aqi/year=YYYY/daily_aqi_by_county_YYYY.csv` | 10 cột; 6 file, 1.955.380 dòng |
| Site JDBC | `/air_quality/jdbc/aqs_sites.csv` | 28 cột snake_case; 20.994 dòng |
| Monitor JDBC | `/air_quality/jdbc/aqs_monitors.csv` | 32 cột snake_case; 370.090 dòng |
| Daily AQI JDBC | `/air_quality/jdbc/daily_aqi_by_county.csv` | 10 cột snake_case; 1.955.380 dòng |

CSV UTF-8, header ở từng file; đọc bằng CSV parser hỗ trợ quote và comma trong text, không split(','). JDBC quote các trường không NULL, NULL xuất trường rỗng. Không đọc đồng thời raw và JDBC của cùng dataset để tránh nhân đôi số liệu. JDBC dùng dữ liệu đầy đủ, bao gồm metadata lịch sử và các mã ngoài 6 chất; lọc phạm vi tại tầng phân tích, không sửa raw. Mã định danh dạng STRING/VARCHAR (không mất 0 đầu); tên cột JDBC `site_number` ánh xạ thành `site_num` ở Hive/curated. Khóa Site: state_code, county_code, site_num; Monitor thêm parameter_code, poc. Daily AQI: state_code, county_code, aqi_date. `defining_site` là mã trạm xác định AQI, không phải độ phân giải AQI theo trạm. `county Name` là header raw AQI; `Date` -> `aqi_date`. Dùng `Method Code` của hourly thay vì Last Method Code trong metadata. Giữ cả giờ địa phương và GMT, đơn vị, qualifier; không thay missing bằng 0.

### Hourly: thứ tự 24 cột (raw -> curated đề xuất)

| # | EPA raw | Curated | Kiểu phân tích đề xuất |
|---|---|---|---|
|1|State Code|state_code|STRING|
|2|County Code|county_code|STRING|
|3|Site Num|site_num|STRING|
|4|Parameter Code|parameter_code|STRING|
|5|POC|poc|STRING|
|6|Latitude|latitude|DOUBLE nullable|
|7|Longitude|longitude|DOUBLE nullable|
|8|Datum|datum|STRING|
|9|Parameter Name|parameter_name|STRING|
|10|Date Local|date_local|DATE|
|11|Time Local|time_local|STRING|
|12|Date GMT|date_gmt|DATE|
|13|Time GMT|time_gmt|STRING|
|14|Sample Measurement|sample_measurement|DOUBLE|
|15|Units of Measure|units_of_measure|STRING|
|16|MDL|mdl|DOUBLE nullable|
|17|Uncertainty|uncertainty|DOUBLE nullable|
|18|Qualifier|qualifier|STRING nullable|
|19|Method Type|method_type|STRING|
|20|Method Code|method_code|STRING|
|21|Method Name|method_name|STRING|
|22|State Name|state_name|STRING|
|23|County Name|county_name|STRING|
|24|Date of Last Change|date_of_last_change|DATE nullable|

Không có Event Type, Sample Duration hoặc Pollutant Standard trong 24 cột hourly này. Không tạo giá trị giả cho chúng. Khóa nghi trùng của TV1: Site + parameter_code + poc + date_local + time_local + method_code; không mặc định duy nhất. Không xóa bản ghi chỉ vì nồng độ âm hoặc qualifier khi chưa thống nhất quy tắc.

### JDBC: thứ tự cột

Site: `state_code,county_code,site_number,latitude,longitude,datum,elevation,land_use,location_setting,site_established_date,site_closed_date,met_site_state_code,met_site_county_code,met_site_site_number,met_site_type,met_site_distance,met_site_direction,gmt_offset,owning_agency,local_site_name,address,zip_code,state_name,county_name,city_name,cbsa_name,tribe_name,extraction_date`.

Monitor: `state_code,county_code,site_number,parameter_code,parameter_name,poc,latitude,longitude,datum,first_year_of_data,last_sample_date,monitor_type,networks,reporting_agency,pqao,collecting_agency,exclusions,monitoring_objective,last_method_code,last_method,measurement_scale,measurement_scale_definition,naaqs_primary_monitor,qa_primary_monitor,local_site_name,address,state_name,county_name,city_name,cbsa_name,tribe_name,extraction_date`.

Daily AQI: `state_name,county_name,state_code,county_code,aqi_date,aqi,category,defining_parameter,defining_site,number_of_sites_reporting`. MySQL lưu AQI và số trạm INT UNSIGNED, ngày DATE; metadata còn lại ngoài khóa TEXT NULL. Hive đọc CSV staging dạng STRING rồi cast trong view có kiểm tra. Không dùng delimiter đơn giản.

## TV3 -> TV4 (đề xuất, cần hai người duyệt)

- `/air_quality/curated/measurements/year=YYYY/parameter_code=XXXXX/` : đề xuất Parquet hoặc CSV UTF-8 với quy ước header ghi rõ; chọn một format cùng TV4 trước khi chạy. Nếu partition column dùng Hive, không khai báo trùng parameter_code trong DDL; dùng schema staging/view phù hợp với format. Không đọc raw như curated.
- `/air_quality/reject/hourly/year=YYYY/parameter_code=XXXXX/`: giữ bản ghi gốc hoặc raw payload, source_file, reject_reason; mỗi dòng bị reject có một định danh hoặc quy tắc đếm rõ.
- `/air_quality/output/pig/quality_summary/`: file_name, year, parameter_code, input_rows, valid_rows, reject_rows, duplicate_candidates, missing_by_column, qualifier counts. Đối chiếu input = valid + reject + intentional_filtered (nếu có); không đếm trùng.
- `/air_quality/logs/flume/`: Flume nhận file JSONL đã đóng trong `AQ_LOG_SPOOL`, dùng job_id duy nhất; không làm log giả. Không đặt file đang ghi trong spool. Agent chạy riêng, kiểm tra sink thật. TV3 tự quyết định config channel/sink và kiểm thử.

## TV4 -> TV5 (đề xuất)

Giữ tên bảng kế hoạch: fact_hourly_measurement, fact_daily_summary (county/day), dim_site, dim_monitor, agg_hourly_by_site, agg_monthly_by_area, aqi_attention_events, data_quality_summary. Các view dashboard: dashboard_kpi, dashboard_station_map, dashboard_trend, dashboard_aqi_events, dashboard_data_quality, dashboard_pipeline_status. TV4 công bố tên cột/kiểu/đơn vị/filter và đường dẫn export chính thức cho TV5, đề xuất `/air_quality/output/dashboard/<view>/`. TV5 đọc bảng tổng hợp hoặc CSV/Parquet export trên máy mình, không quét raw 46 GB khi đổi bộ lọc.

AQI attention events: nhóm theo state_code + county_code, ngày liên tiếp; lưu date_start, date_end, duration_days, max_aqi; defining_parameter/site là thuộc tính của từng ngày (không tự gán sự kiện cho monitor). Ngưỡng nội bộ cần ghi rõ. Xu hướng hourly nhóm theo parameter_code + units_of_measure; mean/min/max/count, không trộn đơn vị. Map dùng site coordinates và ghi rõ phạm vi lọc. Quality báo rõ phạm vi kiểm định mẫu/full.

## TV5 điều phối

Chạy setup trước DAG (MySQL, tài khoản đọc, Hadoop, credentials). Task ingestion gọi `bash 02_Hadoop/scripts/run_ingestion.sh sample|full`; task JDBC gọi `bash 04_JDBC/run_jdbc_logged.sh` sau khi MySQL đã nạp; verify task gọi `bash 02_Hadoop/scripts/verify_outputs.sh sample|full`. Không gọi sudo trong task. Raw và JDBC có thể chạy song song sau khi các CSV bổ trợ đã có; cách đơn giản là tuần tự. Flume agent chạy độc lập, kiểm tra log theo run/job rồi Pig -> Hive -> verify -> export. Exit code khác 0 là thất bại; không dùng log cũ làm bằng chứng chạy mới. Không chạy nhiều job ghi cùng target đồng thời. Chưa có DAG thực tế được TV5 xác nhận.

## Minh chứng và hạn chế

TV2 ngày 09/12: 48 file HDFS gồm 47 CSV và 1 báo cáo; 46.560.634.196 byte, 374 block, HEALTHY, replication 1. MySQL -> JDBC: 2.346.464 dòng, đối chiếu số dòng và mẫu, không khẳng định so toàn bộ từng giá trị. Hourly sâu 10 file mẫu (2020–2021), không kết luận 26 file chưa quét không có lỗi. Số bản ghi toàn bộ hourly chưa được xác định. Các path curated/Hive/DAG là đề xuất, không phải bằng chứng đã chạy.

### Run ID dùng chung khi tích hợp
Airflow đặt biến môi trường `AQ_RUN_ID` bằng run_id của DAG cho các task TV2, TV3, TV4; mỗi file log có `job_id` duy nhất độc lập. Nếu chạy tay và không đặt biến này, script tự tạo run_id. TV3/TV5 phải xác minh log của đúng run_id, không dùng log cũ. Các file log hoàn chỉnh được đưa vào spool sau khi đóng.
