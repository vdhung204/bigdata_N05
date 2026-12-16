> **Trạng thái 16/12/2026:** Run TV4 20261215T162455Z đã hoàn thành phạm vi 18 partition 2023–2025 và đã tạo host export cho TV5. Runbook dưới đây mô tả cách tái triển khai có kiểm soát, không phải việc TV2/TV4 cần chạy lại trong bước tích hợp Dashboard. Trước khi chạy runner lần nữa phải kiểm tra target, backup, manifest và xác nhận của TV4. Dùng main mới nhất; không checkout nhánh cũ chỉ vì lệnh trong tài liệu lịch sử.
>
# Chạy Hive 4.0.1 bằng Docker cho TV4

## Phạm vi triển khai hiện tại

TV4 sử dụng dữ liệu Hourly đã được TV3 xử lý trong ba năm **2023, 2024, 2025**, với sáu parameter code:

`44201`, `42401`, `42101`, `42602`, `88101`, `81102`.

Phạm vi nghiệm thu là **18 partition** (3 năm × 6 parameter code). HDFS CURATED hiện còn phạm vi 2023–2025. Docker CURATED phải khớp chính xác phạm vi này; nếu còn file cũ 2020–2022 hoặc thiếu file, runner sẽ dừng và không tự xóa dữ liệu. Không chạy lại TV3/Pig và không nạp lại ba CSV JDBC.

## Môi trường

- Docker Compose service: `hive4`, image Apache Hive 4.0.1.
- HiveServer2: `127.0.0.1:11000 -> container:10000`.
- Hive Web UI: `127.0.0.1:11002 -> container:10002`.
- Repository branch: `main` (lấy commit mới nhất đã được nhóm chốt).
- Repository phải nằm trong WSL Ubuntu trên ổ D; chạy từ thư mục gốc repo.

## Chạy TV4

Trong WSL Ubuntu:

```bash
cd /home/duong/bigdata_N05_tv2_full_review
git pull --ff-only

docker version
docker compose version
docker ps --filter name=n05-tv4-hive4-1
hdfs dfsadmin -safemode get

bash 07_Hive/docker/run_tv4_pipeline_and_push.sh
```

Không chuyển sang branch khác. Runner kiểm tra branch hiện tại, Docker, HDFS và Hive container trước khi làm việc.

## Cách runner xử lý dữ liệu

1. Kiểm tra HDFS có đúng 18 partition CURATED (2023–2025 × 6 parameter code).
2. Đọc manifest bàn giao trước đó trong Docker volume; nếu manifest cũ chỉ còn trong host evidence (định dạng stage_manifest.json từ lần chạy trước), runner dùng bản đó. Từng file CURATED phải khớp kích thước HDFS và SHA-256. Nếu thiếu manifest, thiếu/thừa file, sai kích thước hoặc sai checksum, runner dừng và không ghi đè dữ liệu.
3. Giữ nguyên các file CURATED đã xác minh; không truyền lại payload CURATED.
4. Lọc đúng 18 quality summary và 18 Flume log theo năm/parameter code; kiểm tra đủ cặp và đối chiếu `input_rows = valid_rows + reject_rows`.
5. Truyền quality/Flume/reject vào thư mục staging tạm trong Docker volume, xác minh SHA-256, sau đó chỉ thay thư mục quality/Flume/reject. CURATED không bị thay thế.
6. Chạy Hive full pipeline, tái sử dụng `dim_site`, `dim_monitor`, `fact_daily_summary`; không nạp lại CSV JDBC.
7. Xóa metadata partition cũ 2020–2022 khỏi staging và fact, repair staging từ 18 partition hiện có, nạp fact Hourly 2023–2025.
8. Chạy assertion 18 partition và kiểm tra độc lập 14.326 AQI events từ bộ Daily AQI JDBC hiện có.
9. Xuất sáu bộ Parquet cho TV5, tạo counts/checksum và lưu evidence. Parquet payload không được push lên GitHub.

## Sáu bộ Parquet bàn giao TV5

- `dashboard_kpi`
- `dashboard_station_map`
- `dashboard_trend`
- `dashboard_aqi_events`
- `dashboard_data_quality`
- `dashboard_pipeline_status`

Output trong container: `/air_quality/output/dashboard/`.

Output trên host: `11_Results/TV4_DASHBOARD_EXPORT_FULL_<run_id>/`.

Handoff note: `11_Results/tv4_full_handoff/<run_id>/README.md`.

## Bảo toàn dữ liệu

- Không chạy `docker compose down -v`; lệnh này xóa named volumes.
- Không chạy `git reset --hard` hoặc `git clean`.
- Không xóa `hive_air_quality`, `hive_warehouse` hoặc `hive_metastore`.
- Runner backup quality/Flume/reject hiện tại tại `/air_quality/_handoff_backups/<run_id>/`.
- CURATED hiện có được giữ nguyên và chỉ được đọc/hash xác minh.
- Hive đọc dữ liệu từ Docker volume `/air_quality`; đây không phải kết nối Hive trực tiếp tới NameNode HDFS của WSL.
- Daily AQI JDBC là nguồn độc lập hiện có; kiểm tra 14.326 sự kiện AQI vẫn giữ nguyên, không thay đổi dữ liệu Hourly scope.

## Dừng dịch vụ mà vẫn giữ dữ liệu

```bash
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml stop
```
