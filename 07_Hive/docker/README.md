# Chạy Hive 4.0.1 bằng Docker cho TV4

Môi trường Docker local dùng volume riêng cho dữ liệu, warehouse và metastore. Đặt ba CSV JDBC và `SHA256SUMS` đã giải nén trong thư mục `n05_jdbc_input` cạnh repo. Chạy từ PowerShell ở thư mục gốc repo.

```powershell
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml up -d --build
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml logs hive4
```

Khi HiveServer2 sẵn sàng, chạy nghiệm thu JDBC và Daily AQI.

```powershell
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml exec -T hive4 bash /workspace/07_Hive/docker/run_in_docker.sh
```

Để nghiệm thu mẫu TV3, giải nén gói bàn giao và kiểm tra `SHA256SUMS.txt`. Giữ cấu trúc `year=2020/parameter_code=88101/` khi chép 20 tệp `part-m-*` vào `/air_quality/curated/measurements/` trong container. Chép `hive_quality_summary.csv` vào `/air_quality/output/pig/quality_summary/` và bản đọc lại của log Flume vào `/air_quality/logs/flume/`. Tên job và run cần khớp với [biên bản bàn giao](../../10_Evidence/TV3/HIVE_HANDOFF_TV4.md).

Chạy tích hợp sau khi đã nạp đủ dữ liệu:

```powershell
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml exec -T hive4 bash /workspace/07_Hive/docker/run_in_docker.sh --tv3-sample
```

Script lưu log, số dòng và kết quả đối chiếu AQI theo lần chạy trong `10_Evidence/TV4/`. Lần chạy có mẫu TV3 còn lưu kết quả kiểm thử Hive và danh sách các tệp Parquet cho TV5.

```powershell
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml stop
```
