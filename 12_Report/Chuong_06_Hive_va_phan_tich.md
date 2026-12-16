# Chương 6 — Lưu trữ phân tích trên Hive, truy vấn và phát hiện sự kiện AQI *(Bản nháp TV4)*

> **Trạng thái tài liệu:** Cập nhật kết quả tích hợp đến 16/12/2026. TV4 là chủ sở hữu DDL/HiveQL, cấu hình, Data Contract và logic phân tích; TV2 là người trực tiếp tiếp nhận, tích hợp và chạy Hive trên máy SUN bằng các thành phần TV4 bàn giao. Lượt tích hợp 18 partition có 89.363.969 dòng fact, 0 reject, 0 duplicate candidates, 6 bộ Parquet Dashboard và 14.326 sự kiện AQI được đối chiếu độc lập. Dashboard đã được TV2 kiểm thử trên export mới: 11/11 test PASS trên cả sáu trang. Phạm vi này chưa đại diện toàn bộ 36 tệp Hourly 2020–2025. Các đường dẫn `/air_quality/...` trong lần chạy Hive là đường dẫn trong named volume Docker (`file:/air_quality`), chưa phải kết nối trực tiếp tới HDFS của TV2/TV3.

---

## 6.1 Mục tiêu và vai trò trong pipeline

Tầng Apache Hive do TV4 phụ trách đóng vai trò kho dữ liệu phân tích (Data Warehouse) của đồ án:
1. Chuẩn hóa dữ liệu đầu vào từ hai nguồn: dữ liệu danh mục & Daily AQI xuất qua Java JDBC và dữ liệu quan trắc theo giờ đã làm sạch từ Pig. TV4 stage các gói đã xác minh vào volume Docker tại `/air_quality/jdbc/`, `/air_quality/curated/measurements/`, `/air_quality/output/pig/quality_summary/` và `/air_quality/logs/flume/`. Đây là đường dẫn trong container, không mặc định là HDFS.
2. Tổ chức mô hình bảng dimension/fact phân vùng theo `year` và `parameter_code`, giữ nguyên các mã định danh dạng chuỗi (`STRING`) và tách biệt đơn vị đo (`units_of_measure`).
3. Thực hiện các truy vấn phân tích xu hướng theo giờ/tháng/năm, phân tích không gian theo trạm/hạt/bang, phát hiện các đợt sự kiện AQI cần chú ý và tổng hợp chất lượng dữ liệu.
4. Công bố và xuất 6 bảng/view chuẩn hóa ra `/air_quality/output/dashboard/<view>/` trong named volume Docker theo [Hợp đồng dữ liệu Dashboard](../07_Hive/DASHBOARD_DATA_CONTRACT.md). TV5 nhận gói Parquet đã copy/đóng gói; không quét lại dữ liệu thô 45,91 GB.

---

## 6.2 Đầu vào và quy ước dữ liệu

| Nguồn | Đường dẫn trong container `/air_quality` | Cấu trúc / Quy mô | Phụ trách |
|---|---|---|---|
| Site Listing (JDBC) | `/air_quality/jdbc/aqs_sites.csv` | 28 cột `snake_case`, 20.994 dòng | TV2 |
| Monitor Listing (JDBC) | `/air_quality/jdbc/aqs_monitors.csv` | 32 cột `snake_case`, 370.090 dòng | TV2 |
| Daily AQI by County (JDBC) | `/air_quality/jdbc/daily_aqi_by_county.csv` | 10 cột `snake_case`, 1.955.380 dòng | TV2 |
| Hourly Curated | `/air_quality/curated/measurements/year=YYYY/parameter_code=XXXXX/` | 24 trường logic (23 cột vật lý + partition), CSV UTF-8 có header; Hive đọc bằng OpenCSVSerde | TV3 |
| Quality Summary | `/air_quality/output/pig/quality_summary/` | Thống kê `input_rows`, `valid_rows`, `reject_rows`, `duplicate_candidates` | TV3 |
| Flume Logs | `/air_quality/logs/flume/` | Bản ghi JSONL vận hành có `run_id`, `job_id`, `component`, `status` | TV3 |

Quy ước ánh xạ và bảo toàn ngữ nghĩa theo [DATA_CONTRACT.md](../00_Docs/DATA_CONTRACT.md):
- Đọc CSV JDBC qua `OpenCSVSerde` (tất cả dạng `STRING`) để xử lý đúng trường có dấu phẩy/ngoặc kép, sau đó chuẩn hóa chuỗi rỗng bằng `NULLIF(TRIM(...), '')` trước khi ép kiểu `INT`, `DOUBLE`, `DATE`.
- Ánh xạ `site_number` (JDBC) thành `site_num` để đồng nhất với dữ liệu Hourly; giữ số `0` đầu cho `state_code`, `county_code`, `site_num`, `parameter_code`, `poc`.
- Không `UNION` dữ liệu raw với dữ liệu JDBC để tránh nhân đôi bản ghi.

---

## 6.3 Môi trường và công cụ triển khai

- Host chạy TV4: Windows với Docker Desktop và Docker Compose v2; lệnh chạy từ PowerShell tại gốc repository.
- Image Hive: `apache/hive:4.0.1`, được build qua `07_Hive/docker/Dockerfile`; Dockerfile bổ sung Python 3.11 cho script kiểm chứng.
- Service: `hive4`; HiveServer2 expose loopback cổng `10000` và cổng `10002`.
- Named volumes: `hive_air_quality:/air_quality`, `hive_warehouse:/opt/hive/data/warehouse`, `hive_metastore:/var/lib/n05_hive`.
- `HIVE_BEELINE_URL` hiện dùng Tez sorter `LEGACY` và giới hạn reducer 12 theo cấu hình Compose. Log truy vấn ghi nhận thực thi trên YARN/Tez; phiên bản Hadoop/Tez bên trong image chưa được capture độc lập, không lấy phiên bản cài native trên WSL2 TV2 để suy ra.
- **Giới hạn quan trọng:** Compose không mount `core-site.xml` hay cấu hình NameNode WSL2. Hive log ghi URI `file:/air_quality/...`, vì vậy dữ liệu của lần nghiệm thu được đọc/ghi trong filesystem của named volume Docker, không phải bằng chứng Hive đọc trực tiếp HDFS.

---

## 6.4 Thiết kế mô hình bảng và phân vùng Hive

Chi tiết DDL nằm tại [01_create_tables.hql](../07_Hive/ddl/01_create_tables.hql) và script nạp JDBC tại [02_load_jdbc_tables.hql](../07_Hive/ddl/02_load_jdbc_tables.hql):

- **Nhóm bảng Staging (`stg_*`)**: đọc các tệp đã stage trong volume Docker tại `/air_quality` (`stg_aqs_sites`, `stg_aqs_monitors`, `stg_daily_aqi_by_county`, `stg_curated_hourly`, `stg_pig_quality_summary`, `stg_flume_logs`).
- **Nhóm Dimension & Daily Fact**:
  - `dim_site`: khóa trạm `(state_code, county_code, site_num)`.
  - `dim_monitor`: khóa monitor `(state_code, county_code, site_num, parameter_code, poc)`.
  - `fact_daily_summary`: chỉ số AQI theo hạt/ngày `(state_code, county_code, aqi_date)`.
- **Nhóm Hourly Fact & Tổng hợp**:
  - `fact_hourly_measurement`: lưu trữ dạng `PARQUET`, phân vùng động `PARTITIONED BY (year INT, parameter_code STRING)`, lọc trong phạm vi 2020–2025 và 6 mã thông số của đồ án.
  - `agg_hourly_by_site`: tổng hợp `COUNT`, `AVG`, `MIN`, `MAX` theo `(year, parameter_code, units_of_measure, state_code, county_code, site_num, date_local, time_local)`.
  - `agg_monthly_by_area`: tổng hợp theo tháng, khu vực (bang/hạt), tách riêng theo `parameter_code` và `units_of_measure`, kèm số trạm hoạt động (`active_sites`).
  - `aqi_attention_events`: các đợt ngày liên tiếp có `AQI >= 101` theo từng hạt.
  - `data_quality_summary`: tỷ lệ hợp lệ, lỗi và nghi trùng từ Pig.

---

## 6.5 Các truy vấn phân tích và quy tắc AQI

1. **Xu hướng thời gian** ([02_trend_analysis.hql](../07_Hive/queries/02_trend_analysis.hql)): thống kê biến động theo giờ trong ngày (`time_local`) và theo năm-tháng (`year_month`), luôn tách theo `parameter_code` và `units_of_measure`.
2. **Phân tích không gian** ([03_spatial_analysis.hql](../07_Hive/queries/03_spatial_analysis.hql)): xếp hạng bang/hạt theo nồng độ trung bình có trọng số theo số mẫu (`SUM(mean * count) / SUM(count)`) và phân tích theo `location_setting`, `land_use` khi `JOIN` đủ khóa Site với `dim_site`.
3. **Phát hiện đợt sự kiện AQI cần chú ý** ([04_aqi_events.hql](../07_Hive/queries/04_aqi_events.hql)):
   - Dùng trực tiếp `aqi` do US EPA công bố trong `Daily AQI by County` ở cấp hạt/ngày, **không** tự tính AQI từ phép đo hourly đơn lẻ.
   - Gom các ngày liên tiếp có `AQI >= 101` theo từng `(state_code, county_code)` bằng kỹ thuật gaps-and-islands (`DATE_SUB(aqi_date, ROW_NUMBER() ...)`).
   - Áp dụng ngưỡng phân loại nội bộ (`101–150`, `151–200`, `> 200`) để phục vụ phân tích của đồ án (không thay thế cảnh báo chính thức).
   - Lưu `date_start`, `date_end`, `duration_days`, `max_aqi`, `avg_aqi`, và giữ `peak_defining_parameter`, `peak_defining_site` ở cấp ngày đạt đỉnh (`peak_date`), không quy gán cả đợt nhiều ngày cho một monitor duy nhất.
4. **Chất lượng dữ liệu & 6 Dashboard Views** ([05_data_quality.hql](../07_Hive/queries/05_data_quality.hql), [06_dashboard_views.hql](../07_Hive/queries/06_dashboard_views.hql)): xuất 6 view dạng Parquet ra `/air_quality/output/dashboard/<view>/` trong named volume Docker.

---

## 6.6 Kết quả thực thi và kiểm chứng

- Ngày 12/12/2026, Hive 4.0.1 chạy trên Docker với ba CSV JDBC đã xác minh SHA-256. `dim_site` có **20.994** dòng, `dim_monitor` có **370.090** dòng và `fact_daily_summary` có **1.955.380** dòng. [Bảng kiểm đếm Hive](../10_Evidence/TV4/jdbc_aqi_20261212T090759Z/jdbc_aqi_counts.txt)
- Hive xuất **14.326 đợt AQI**. Script Python đọc trực tiếp CSV Daily AQI và đối chiếu tất cả các đợt theo mã đợt, khoảng ngày, độ dài, AQI đỉnh, số ngày theo ngưỡng và thông tin ngày đỉnh. [Log đối chiếu](../10_Evidence/TV4/jdbc_aqi_20261212T090759Z/aqi_comparison.log)
- Ngày 13/12/2026, TV4 đối chiếu SHA-256 của 20 tệp từ gói TV3 và nạp mẫu PM2.5 năm 2020 (`88101`). Bảng staging và fact đều có **7.528.605 dòng**. Truy vấn kiểm tra xác nhận dữ liệu ngày và giá trị đo có mặt, mã bang giữ số 0 đầu, báo cáo chất lượng ghi 0 reject và log Flume khớp lần chạy của TV3. [Log nghiệm thu mẫu](../10_Evidence/TV4/tv3_sample_20261213T081241Z/tv3_sample_checks.log)
- Ngày 15/12/2026, **TV2 trực tiếp thực hiện lượt tích hợp Hive trên máy SUN** bằng DDL/HiveQL, cấu hình và Data Contract do TV4 bàn giao; TV4 phối hợp xác nhận schema, truy vấn và ý nghĩa kết quả. Kết quả staging/fact có đủ **18/18 partition** và **89.363.969 dòng fact**; quality reconciliation xác nhận `input_rows = valid_rows + reject_rows`, **0 reject** và **0 duplicate candidates**. Các trường bắt buộc của fact đều đủ 89.363.969 dòng; sáu bộ Parquet Dashboard được xuất. 14.326 sự kiện AQI được đối chiếu độc lập với CSV Daily AQI. [Log pipeline](../10_Evidence/TV4/host_runs/tv4_full_pipeline_20261215T162455Z.log) · [Kiểm tra TV3/TV4](../10_Evidence/TV4/tv3_full_20261215T163138Z/tv3_full_checks.log) · [Export counts](../10_Evidence/TV4/full_export_20261215T162455Z/export_counts.tsv). Phạm vi này là 18 partition/3 năm, không phải toàn bộ 36 tệp 2020–2025.
- Các truy vấn xu hướng và không gian đã chạy trên mẫu. Bảng xu hướng xuất **5.484 dòng tổng hợp** theo tháng, khu vực và đơn vị đo, với tổng `sample_count` khớp **7.528.605**. Bản đồ xuất **20.987** trạm có tọa độ, mỗi khóa trạm xuất hiện một lần. TV4 đã xuất đủ sáu bộ Parquet từ Hive. Các tệp nằm trong named volume Docker; gói mẫu chuyển cho TV5 được đóng tại `11_Results/TV4_DASHBOARD_PM25_2020.zip`. [Log tổng hợp và xuất Parquet](../10_Evidence/TV4/tv3_sample_20261213T081241Z/hive_resume.log)

---

## 6.7 Nhận xét và hạn chế

- Phần Dimension (`dim_site`, `dim_monitor`) và `fact_daily_summary` / `aqi_attention_events` độc lập với dữ liệu Hourly nên có thể triển khai và kiểm chứng ngay trên gói `TV4_JDBC_DATA.zip`.
- Phạm vi TV4 đã nghiệm thu hiện là Hive 4.0.1 trong Docker Compose, đọc/ghi trên named volume. Cần kiểm tra `hadoop getconf -confKey fs.defaultFS` trong container và thiết kế kết nối riêng trước khi tuyên bố Hive đọc trực tiếp HDFS của TV2/TV3.
- `aqs_monitors` chứa cả dữ liệu lịch sử và các thông số ngoài 6 chất mục tiêu nên cần lọc phạm vi ở tầng truy vấn/view thay vì xóa khỏi bảng danh mục.
- Lần chạy Docker dùng bộ sắp xếp Tez `LEGACY` cùng giới hạn 12 reducer. TV4 đã có kết quả Hourly cho mẫu PM2.5 2020 và lần chạy 18 partition trong 3 năm. Chưa có bằng chứng TV4 đã xử lý đủ toàn bộ 36 tệp Hourly 2020–2025; Airflow TV5 đã nghiệm thu chỉ đọc handoff hiện hữu ngày 16/12/2026, nhưng chưa nghiệm thu ETL end-to-end.


## 6.8. Phân định phát triển thành phần và vận hành tích hợp

TV4 chịu trách nhiệm thiết kế DDL/HiveQL, cấu hình Hive 4.0.1 Docker Compose, truy vấn phân tích, Data Contract và hướng dẫn xuất Parquet. TV2 tiếp nhận các thành phần này, kết hợp đầu vào JDBC và Curated/Quality/Flume của pipeline chung, điều chỉnh đường dẫn và trực tiếp chạy lượt tích hợp trên máy SUN. TV4 phối hợp xác nhận schema, truy vấn và số liệu. Cách phân định này phản ánh đúng người phát triển thành phần và người vận hành môi trường tích hợp; không làm thay đổi quyền tác giả của TV4.

Kết quả 18 partition được lưu trong evidence TV4 và dùng làm nguồn cho Dashboard. Hive trong lượt chạy này đọc/ghi trên Docker named volume (`file:/air_quality`); không được mô tả thành Hive truy vấn trực tiếp HDFS WSL2.


## 6.9. Đối chiếu kết quả Hive trong lượt Airflow cuối

Task validate_hive_partitions_quality_18 xác nhận đủ 18 staging/fact partition, quality summary 18 dòng và KPI khớp tổng input/valid/reject/duplicate. Task Dashboard đọc sáu Parquet view và đối chiếu số dòng với bảng Hive tương ứng; tất cả đạt. Lượt kiểm định chỉ dùng metadata và truy vấn tổng hợp, không chạy lại Hive transformation, không quét lại toàn bộ fact và không ghi dữ liệu. Hive vẫn sử dụng Docker named volume; không suy diễn thành truy vấn trực tiếp WSL HDFS. [Hive evidence](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/hive.json) · [Dashboard evidence](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/dashboard.json).
