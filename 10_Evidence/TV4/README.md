# TV4 — Minh chứng thực thi Hive & Phân tích

Thư mục này dùng để lưu **minh chứng chạy thật** trên máy TV4 hoặc máy tích hợp (không tạo log giả).

## Nghiệm thu mẫu PM2.5 ngày 13/12/2026

Hive 4.0.1 trên Docker đã đọc đủ 7.528.605 dòng từ gói TV3, ghi đủ vào bảng fact và xuất sáu bộ Parquet. Lần chạy giữ phân vùng fact đã ghi xong và tiếp tục từ bước tổng hợp sau khi điều chỉnh cấu hình Tez cục bộ.

- [Kiểm tra dữ liệu đầu vào](tv3_sample_20261213T081241Z/input_validation.txt)
- [Log nạp phân vùng Hourly](tv3_sample_20261213T081241Z/hive_run.log) và [log tổng hợp, xuất Parquet](tv3_sample_20261213T081241Z/hive_resume.log)
- [Kết quả kiểm thử mẫu và sáu bảng xuất](tv3_sample_20261213T081241Z/tv3_sample_checks.log)
- [Đối chiếu 14.326 đợt AQI](tv3_sample_20261213T081241Z/aqi_comparison.log) và [số dòng của sáu bảng Parquet](tv3_sample_20261213T081241Z/export_counts.tsv)

## Kết quả ngày 12/12/2026

Lần chạy `jdbc_aqi_20261212T090759Z` trên Hive 4.0.1 Docker đã nạp đủ ba CSV JDBC và đối chiếu 14.326 đợt AQI với CSV nguồn. Phạm vi lần chạy này gồm JDBC và Daily AQI. Nghiệm thu Hourly sử dụng dữ liệu curated mà TV3 bàn giao.

- [Log thực thi Hive](jdbc_aqi_20261212T090759Z/hive_run.log)
- [Số dòng trên Hive](jdbc_aqi_20261212T090759Z/jdbc_aqi_counts.txt)
- [Đối chiếu AQI bằng Python](jdbc_aqi_20261212T090759Z/aqi_comparison.log)

## Danh sách minh chứng cần bổ sung sau khi chạy

1. **`env_hive_version.txt`**: đầu ra của `java -version`, `hadoop version`, `hive --version`, `hdfs dfsadmin -report`.
2. **`jdbc_hdfs_upload.log`**: kết quả chạy `bash 07_Hive/scripts/load_jdbc_to_hdfs.sh ...` (gồm `sha256sum -c SHA256SUMS` và `hdfs dfs -ls /air_quality/jdbc`).
3. **`hive_jdbc_aqi_run.log`**: log chạy `bash 07_Hive/scripts/run_jdbc_aqi.sh` (đếm `dim_site` = 20.994, `dim_monitor` = 370.090, `fact_daily_summary` = 1.955.380 và kết quả `aqi_attention_events`).
4. **`local_aqi_verify.log`**: log chạy `python3 07_Hive/scripts/verify_aqi_local.py --input-dir "$HOME/n05_jdbc_input"` đối chiếu 1-1 với `aqi_attention_events` trên Hive (ít nhất 5 sự kiện AQI).
5. **`hive_full_run.log`**: log chạy `bash 07_Hive/scripts/run_hive.sh` sau khi tích hợp `curated` và `quality_summary` từ TV3 (ghi rõ `sample` hay `full`, thời gian chạy từng bước, số dòng đầu ra).
6. **Ảnh chụp màn hình**: DDL `SHOW TABLES;`, `SHOW PARTITIONS fact_hourly_measurement;`, 5 truy vấn đại diện và danh sách file Parquet tại `/air_quality/output/dashboard/`.
