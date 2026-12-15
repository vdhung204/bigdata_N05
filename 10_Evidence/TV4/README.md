# TV4 — Minh chứng thực thi Hive & Phân tích

Thư mục này dùng để lưu **minh chứng chạy thật** trên máy TV4 hoặc máy tích hợp (không tạo log giả).

## Nghiệm thu mẫu PM2.5 ngày 13/12/2026

Hive 4.0.1 chạy bằng Docker Compose đã đọc đủ 7.528.605 dòng từ gói TV3, ghi đủ vào bảng fact và xuất sáu bộ Parquet. Lần chạy giữ phân vùng fact đã ghi xong và tiếp tục từ bước tổng hợp sau khi điều chỉnh cấu hình Tez. Log Hive ghi URI `file:/air_quality/...`; Compose dùng named volume `hive_air_quality:/air_quality` và chưa mount NameNode WSL2. Do đó, kết quả này chứng minh Hive chạy trên Docker với dữ liệu được stage trong volume, không chứng minh kết nối HDFS trực tiếp.

- [Kiểm tra dữ liệu đầu vào](tv3_sample_20261213T081241Z/input_validation.txt)
- [Log nạp phân vùng Hourly](tv3_sample_20261213T081241Z/hive_run.log) và [log tổng hợp, xuất Parquet](tv3_sample_20261213T081241Z/hive_resume.log)
- [Kết quả kiểm thử mẫu và sáu bảng xuất](tv3_sample_20261213T081241Z/tv3_sample_checks.log)
- [Đối chiếu 14.326 đợt AQI](tv3_sample_20261213T081241Z/aqi_comparison.log) và [số dòng của sáu bảng Parquet](tv3_sample_20261213T081241Z/export_counts.tsv)

## Kết quả ngày 12/12/2026

Lần chạy `jdbc_aqi_20261212T090759Z` trên Hive 4.0.1 Docker đã nạp đủ ba CSV JDBC và đối chiếu 14.326 đợt AQI với CSV nguồn. Phạm vi lần chạy này gồm JDBC và Daily AQI. Nghiệm thu Hourly sử dụng dữ liệu curated mà TV3 bàn giao.

- [Log thực thi Hive](jdbc_aqi_20261212T090759Z/hive_run.log)
- [Số dòng trên Hive](jdbc_aqi_20261212T090759Z/jdbc_aqi_counts.txt)
- [Đối chiếu AQI bằng Python](jdbc_aqi_20261212T090759Z/aqi_comparison.log)

## Minh chứng bổ sung còn cần capture trong container

1. **`docker_runtime_versions.txt`**: `docker version`, `docker compose version`, `docker compose ... exec -T hive4 hive --version`, `hadoop version` và kiểm tra phiên bản Tez/JAR bên trong image. Không lấy phiên bản Hadoop/Tez native trên WSL2 TV2 để đại diện cho container.
2. **`filesystem_mode.txt`**: `docker compose ... exec -T hive4 hadoop getconf -confKey fs.defaultFS`, kèm URI thực tế từ Hive log. Lần nghiệm thu hiện tại ghi `file:/air_quality`.
3. **`docker_volume_layout.txt`**: danh sách named volumes và các thư mục `/air_quality/jdbc`, `/air_quality/curated`, `/air_quality/output/dashboard` trong container.
4. **`tv5_export_copy.log`**: log copy sáu bộ Parquet từ container ra host hoặc xác nhận TV5 đã tải gói `11_Results/TV4_DASHBOARD_PM25_2020.zip`.
5. Nếu nhóm quyết định kết nối HDFS trực tiếp: lưu `core-site.xml`/cấu hình mạng đã dùng, `fs.defaultFS`, kiểm tra NameNode/DataNode từ container và truy vấn Hive đọc đúng HDFS path. Chưa đánh dấu hoàn thành trước khi có log thật.
