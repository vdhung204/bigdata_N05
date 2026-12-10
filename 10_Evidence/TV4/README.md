# TV4 — Minh chứng thực thi Hive & Phân tích

Thư mục này dùng để lưu **minh chứng chạy thật** trên máy TV4 hoặc máy tích hợp (không tạo log giả).

## Danh sách minh chứng cần bổ sung sau khi chạy

1. **`env_hive_version.txt`**: đầu ra của `java -version`, `hadoop version`, `hive --version`, `hdfs dfsadmin -report`.
2. **`jdbc_hdfs_upload.log`**: kết quả chạy `bash 07_Hive/scripts/load_jdbc_to_hdfs.sh ...` (gồm `sha256sum -c SHA256SUMS` và `hdfs dfs -ls /air_quality/jdbc`).
3. **`hive_jdbc_aqi_run.log`**: log chạy `bash 07_Hive/scripts/run_jdbc_aqi.sh` (đếm `dim_site` = 20.994, `dim_monitor` = 370.090, `fact_daily_summary` = 1.955.380 và kết quả `aqi_attention_events`).
4. **`local_aqi_verify.log`**: log chạy `python3 07_Hive/scripts/verify_aqi_local.py --input-dir "$HOME/n05_jdbc_input"` đối chiếu 1-1 với `aqi_attention_events` trên Hive (ít nhất 5 sự kiện AQI).
5. **`hive_full_run.log`**: log chạy `bash 07_Hive/scripts/run_hive.sh` sau khi tích hợp `curated` và `quality_summary` từ TV3 (ghi rõ `sample` hay `full`, thời gian chạy từng bước, số dòng đầu ra).
6. **Ảnh chụp màn hình**: DDL `SHOW TABLES;`, `SHOW PARTITIONS fact_hourly_measurement;`, 5 truy vấn đại diện và danh sách file Parquet tại `/air_quality/output/dashboard/`.
