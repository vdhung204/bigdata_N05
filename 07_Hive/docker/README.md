# Chạy Hive 4.0.1 bằng Docker cho TV4

Đây là runbook chính thức cho TV4. Môi trường đã được kiểm chứng là Docker Compose service `hive4` dùng image `apache/hive:4.0.1`. Chạy từ PowerShell tại thư mục gốc repo.

## 1. Chuẩn bị gói JDBC

Tạo thư mục `n05_jdbc_input` **cạnh repo** (cùng cấp với thư mục `bigdata_N05`), giải nén `TV4_JDBC_DATA.zip` vào đó. Bên trong cần có ba CSV và `SHA256SUMS`. Compose mount `../../../n05_jdbc_input:/n05_jdbc_input:ro`; script `run_in_docker.sh` kiểm tra checksum trong container trước khi copy CSV vào volume.

```powershell
docker version
docker compose version
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml up -d --build
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml logs --tail=80 hive4

# Chạy DDL, nạp 3 CSV, Daily AQI và đối chiếu độc lập
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml exec -T hive4 bash /workspace/07_Hive/docker/run_in_docker.sh
```

## 2. Stage mẫu TV3 vào volume Docker

Gói TV3 đã được kiểm chứng gồm curated PM2.5 năm 2020 (`year=2020/parameter_code=88101`), quality summary và log Flume. Sau khi giải nén gói TV3, xác định thư mục chứa 20 tệp `part-m-*`, file quality và log có tên đúng như [biên bản bàn giao TV3](../../10_Evidence/TV3/HIVE_HANDOFF_TV4.md).

Lấy container ID và tạo các thư mục đích:

```powershell
$compose = "07_Hive/docker/docker-compose.yml"
$cid = docker compose -p n05-tv4 -f $compose ps -q hive4
if (-not $cid) { throw "Hive container is not running" }

docker exec $cid mkdir -p `
  /air_quality/curated/measurements/year=2020/parameter_code=88101 `
  /air_quality/output/pig/quality_summary `
  /air_quality/logs/flume
```

Thay ba đường dẫn nguồn dưới đây bằng đường dẫn thực tế sau khi giải nén gói TV3:

```powershell
$curatedDir = "<THU_MUC_CHUA_20_FILE_PART_M>"
$qualityFile = "<DUONG_DAN>/quality_2020_88101_tv3_20261211T181419Z_36053_hive_csv_v1.csv"
$flumeLog = "<DUONG_DAN>/processing_log_tv3_flume_20261212T041527Z_373.1797048931822"

Get-ChildItem -LiteralPath $curatedDir -Filter "part-m-*" -File | ForEach-Object {
  docker cp $_.FullName "$($cid):/air_quality/curated/measurements/year=2020/parameter_code=88101/"
}
docker cp $qualityFile "$($cid):/air_quality/output/pig/quality_summary/"
docker cp $flumeLog "$($cid):/air_quality/logs/flume/"
```

Chạy pipeline tích hợp và truy vấn kiểm chứng:

```powershell
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml exec -T hive4 bash /workspace/07_Hive/docker/run_in_docker.sh --tv3-sample
```

Mốc kiểm chứng của mẫu: `stg_curated_hourly` và `fact_hourly_measurement` đều có **7.528.605 dòng**; quality summary ghi **0 reject**; xu hướng có **5.484 dòng**; bản đồ có **20.987 trạm**; sáu bộ Parquet được tạo. Xem log tại `10_Evidence/TV4/tv3_sample_20261213T081241Z/`.

## 3. Lấy Parquet để bàn giao TV5

Các file output nằm trong named volume `hive_air_quality`, không tự xuất hiện trong thư mục repo trên host. Copy thư mục dashboard ra máy host:

```powershell
$compose = "07_Hive/docker/docker-compose.yml"
$cid = docker compose -p n05-tv4 -f $compose ps -q hive4
New-Item -ItemType Directory -Force .\11_Results\TV4_DASHBOARD_EXPORT | Out-Null
docker cp "$($cid):/air_quality/output/dashboard" ".\11_Results\TV4_DASHBOARD_EXPORT\"
```

Gói Parquet mẫu đã được đóng gói trong repo tại `11_Results/TV4_DASHBOARD_PM25_2020.zip`. TV5 có thể dùng gói này làm đầu vào mẫu; trước khi dùng full cần nhận export tương ứng với toàn bộ phạm vi dữ liệu đã xử lý.

## 4. Lưu trữ và dừng dịch vụ

Compose hiện có ba named volumes:

- `hive_air_quality` → `/air_quality`
- `hive_warehouse` → `/opt/hive/data/warehouse`
- `hive_metastore` → `/var/lib/n05_hive`

Log Hive có URI `file:/air_quality/...`, nên kết quả hiện tại được lưu trong filesystem của volume Docker. Compose chưa mount Hadoop `core-site.xml` hay kết nối NameNode WSL2; **không được ghi nhận đây là Hive đọc trực tiếp HDFS**.

Dừng container nhưng giữ dữ liệu:

```powershell
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml stop
```

Không chạy `docker compose down -v` khi muốn giữ dữ liệu, vì lệnh đó xóa named volumes.