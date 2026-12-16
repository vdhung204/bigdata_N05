# Data contract N05 — v1.1, cập nhật phạm vi tích hợp 16/12/2026

Nguồn chuẩn: `01_Dataset/manifest/manifest_hourly.csv` và `manifest_supplementary.csv` do TV1 sở hữu; `README_dataset.md`, `01_Dataset/data_dictionary/data_dictionary.xlsx`. Không ghi đè hoặc tạo manifest nguồn thứ hai. Dataset nguồn vẫn gồm 36 ZIP Hourly (2020–2025, 1.397.053.515 byte nén) và 8 ZIP bổ trợ. **Phạm vi Curated/Hive đã nghiệm thu hiện tại là 18 partition (2023–2025 × sáu mã EPA), không phải 36 partition.** Các quy ước schema downstream dưới đây là hợp đồng áp dụng cho pipeline đã chạy. Quyết định Java JDBC thay Sqoop và Airflow thay Oozie phải được giảng viên chấp nhận nếu đề bài bắt buộc các công cụ đó.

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

## TV3 -> TV4 (đã chốt theo output chạy thật)

- `/air_quality/curated/measurements/year=YYYY/parameter_code=XXXXX/`: CSV UTF-8, 23 cột vật lý; `parameter_code` và `year` lấy từ partition HDFS/Hive, không lặp trong CSV. Mỗi part file có header; bước clean/quality lọc header lặp. Schema logic Hourly vẫn là 24 trường theo bảng phía trên. Không đọc raw như curated.
- `/air_quality/reject/hourly/year=YYYY/parameter_code=XXXXX/`: CSV UTF-8, 29 cột gồm 24 trường gốc, cột dư thứ 25 nếu có, source_file, source_year, source_parameter_code và reject_reason. Mỗi dòng reject xuất hiện một lần.
- `/air_quality/output/pig/quality_summary/`: CSV 9 cột theo DDL TV4: file_name, year, parameter_code, input_rows, valid_rows, reject_rows, duplicate_candidates, missing_by_column, qualifier_counts. Đối chiếu input = valid + reject theo từng file/partition; không đếm trùng.
- `/air_quality/logs/flume/`: Flume nhận JSONL đã đóng trong `AQ_LOG_SPOOL`, dùng job_id duy nhất; không đặt file đang ghi trong spool. Agent chạy độc lập và phải kiểm tra sink thật.

**Phạm vi TV3/TV4 đã nghiệm thu:** 18 partition cho 2023–2025 × sáu mã EPA; 89.363.969 input/valid, 0 reject, 0 duplicate candidates, 229 curated part files, 18 quality CSV, 18 Flume logs. Không diễn giải kết quả này thành toàn bộ 36 partition 2020–2025.

## TV4 -> TV5 (đã bàn giao sáu view cốt lõi)

Các bảng phân tích gồm fact_hourly_measurement, fact_daily_summary (county/day), dim_site, dim_monitor, agg_hourly_by_site, agg_monthly_by_area, aqi_attention_events và data_quality_summary. Sáu view Parquet bàn giao hiện tại: dashboard_kpi, dashboard_station_map, dashboard_trend, dashboard_aqi_events, dashboard_data_quality, dashboard_pipeline_status.

Host export của run 20261215T162455Z: `11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z/`. Có 14 part files; station map có chín part. Parquet payload không commit lên Git; chuyển thư mục export và kiểm tra checksum trước khi dùng.

Hive 4.0.1 đang chạy trong Docker Compose; URI file:/air_quality cho thấy dữ liệu nằm trong named volume Docker. Compose chưa mount NameNode WSL2; chưa có bằng chứng Hive đọc trực tiếp HDFS. TV5 không được giả định có thể dùng HDFS dfs -get để lấy export này.

Hai view dashboard_trend_detail và dashboard_aqi_daily là mở rộng, chưa nằm trong lần bàn giao sáu view này. Publisher TV5 phải dùng sáu view cốt lõi là bắt buộc và hai view mở rộng optional, hoặc TV4 phải tạo hai export đó trước khi TV5 bắt buộc chúng.

AQI attention events: nhóm theo state_code + county_code, ngày liên tiếp; lưu date_start, date_end, duration_days, max_aqi; defining_parameter/site là thuộc tính của từng ngày (không tự gán sự kiện cho monitor). Ngưỡng nội bộ cần ghi rõ. Xu hướng hourly nhóm theo parameter_code + units_of_measure; mean/min/max/count, không trộn đơn vị. Map dùng site coordinates và ghi rõ phạm vi lọc. Quality báo rõ phạm vi kiểm định mẫu/full.

## TV5 điều phối

DAG hiện tại có 10 task và chỉ nhận scope sample hoặc sample_pm; không hỗ trợ full 18 partition. Task full manifest/raw của TV2 không chứng minh TV3/Hive/Dashboard đã xử lý full. Chạy setup trước DAG (MySQL, tài khoản đọc, Hadoop, credentials). Task ingestion gọi entrypoint TV2 theo sample; task JDBC gọi Java JDBC wrapper sau khi MySQL đã nạp; Pig/Hive chạy theo wrapper TV3/TV4. Không gọi sudo trong task. Flume agent chạy độc lập, kiểm tra log theo run/job rồi Pig -> Hive -> verify -> export. Exit code khác 0 là thất bại; không dùng log cũ làm bằng chứng chạy mới. Không chạy nhiều job ghi cùng target đồng thời.

Publisher hiện yêu cầu tám view trong khi TV4 mới bàn giao sáu view cốt lõi; phải đồng bộ contract. Đường dẫn Parquet hiện nằm trong Docker volume và đã copy ra host, không được mặc định có sẵn trên HDFS.

## Minh chứng và hạn chế

**Cập nhật 16/12/2026:** TV4 đã nghiệm thu 18 partition 2023–2025, 89.363.969 valid, 0 reject, 0 duplicate candidates, sáu Parquet exports; xem `10_Evidence/TV4/README.md`. TV5 code đã có trong main, nhưng Dashboard trên export 18 partition và Airflow live end-to-end vẫn là việc chờ kiểm thử.

TV2 ngày 09/12: 48 file HDFS gồm 47 CSV và 1 báo cáo; 46.560.634.196 byte, 374 block, HEALTHY, replication 1. MySQL -> JDBC: 2.346.464 dòng, đối chiếu số dòng và mẫu, không khẳng định so toàn bộ từng giá trị. Hourly sâu 10 file mẫu (2020–2021), không kết luận 26 file chưa quét không có lỗi. Số bản ghi toàn bộ hourly chưa được xác định. Các path curated/Hive/DAG là đề xuất, không phải bằng chứng đã chạy.

### Run ID dùng chung khi tích hợp
Airflow đặt biến môi trường `AQ_RUN_ID` bằng run_id của DAG cho các task TV2, TV3, TV4; mỗi file log có `job_id` duy nhất độc lập. Nếu chạy tay và không đặt biến này, script tự tạo run_id. TV3/TV5 phải xác minh log của đúng run_id, không dùng log cũ. Các file log hoàn chỉnh được đưa vào spool sau khi đóng.
