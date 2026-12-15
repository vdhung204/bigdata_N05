# Chạy Hive 4.0.1 bằng Docker cho TV4

Đây là runbook chính thức cho TV4. Môi trường đã được kiểm chứng là Docker Compose service `hive4` dùng image `apache/hive:4.0.1`. Chạy từ PowerShell tại thư mục gốc repo.

## Cổng kết nối

- Host WSL2: `127.0.0.1:11000 -> container:10000` (HiveServer2).
- Host WSL2: `127.0.0.1:11002 -> container:10002` (Hive Web UI).
- Beeline chạy bên trong container vẫn kết nối `localhost:10000`; không đổi JDBC URL nội bộ. Mapping 11000/11002 tránh xung đột với Hive native đang chiếm cổng host 10000/10002.

## Triển khai full TV4 bằng một lệnh (khuyến nghị)

Đây là luồng triển khai chính thức sau khi TV3 đã xử lý đủ 36 partition trên HDFS. Script host tự stream dữ liệu từ HDFS của WSL2 sang Docker volume, không yêu cầu tạo thêm bản sao 38+ GB trên host.

`bash
git fetch origin
git switch --track origin/feat/tv3-full-hive-verification-20261215
git pull --ff-only
bash 07_Hive/docker/run_tv4_pipeline_and_push.sh
`

Runner thực hiện theo thứ tự:

1. Đọc curated, 36 quality summary và 36 Flume log từ HDFS local.
2. Kiểm tra đủ 36 partition (2020-2025 x 6 parameter codes), kiểm tra schema và đối chiếu input/valid/reject.
3. Stream từng file vào thư mục staging tạm trong Docker volume; tính SHA-256 trong lúc truyền và xác minh lại bên trong container.
4. Chỉ sau khi checksum và phạm vi đạt, thay các thư mục đầu vào đang dùng. Dữ liệu mẫu cũ được giữ trong `/air_quality/_handoff_backups/<run_id>/`.
5. Chạy full Hive pipeline, tái sử dụng các bảng JDBC đã nạp; không nạp lại ba CSV.
6. Chạy assertion full 36 partition, đối chiếu độc lập sự kiện Daily AQI.
7. Copy đủ sáu bộ Parquet ra `11_Results/TV4_DASHBOARD_EXPORT_FULL_<run_id>/`, lưu checksum/count và push minh chứng nhỏ lên GitHub.

Chi tiết: [TV4_FULL_DEPLOYMENT.md](TV4_FULL_DEPLOYMENT.md).

Nếu local checkout đang có dữ liệu/minh chứng chưa commit, bảo toàn chúng trước khi chuyển nhánh. Không dùng `git reset --hard`, `git clean` hoặc `docker compose down -v`.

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

Chạy pipeline tích hợp và truy vấn kiểm chứng mẫu:

```powershell
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml exec -T hive4 bash /workspace/07_Hive/docker/run_in_docker.sh --tv3-sample
```

Mốc kiểm chứng của mẫu: `stg_curated_hourly` và `fact_hourly_measurement` đều có **7.528.605 dòng**; quality summary ghi **0 reject**; xu hướng có **5.484 dòng**; bản đồ có **20.987 trạm**; sáu bộ Parquet được tạo. Xem log tại `10_Evidence/TV4/tv3_sample_20261213T081241Z/`.

## 3. Stage full 36 file TV3 vào volume Docker

Chỉ thực hiện sau khi TV3 đã hoàn tất kiểm tra 36 quality summary và xác nhận từng partition. Kết quả audit ngày 15/12/2026 cho thấy curated có 36/36 partition, quality có 36 CSV, Flume có 36 log; tổng curated HDFS khoảng 38,17 GB. Vì vậy, cần chuẩn bị ổ đĩa còn trống đủ lớn ở máy trung chuyển và máy TV4.

### 3.1 Xuất dữ liệu từ HDFS trên máy TV3

Chạy trong WSL2 của TV3. Đổi `EXPORT` sang ổ đĩa/thư mục có đủ dung lượng nếu cần:

```bash
set -euo pipefail

EXPORT="/mnt/d/N05_TV3_HANDOFF_20261215"

mkdir -p "$EXPORT"/{curated,reject,output/pig,logs}

df -h "$EXPORT"
hdfs dfs -du -s -h /air_quality/curated/measurements
hdfs dfs -du -s -h /air_quality/reject/hourly
hdfs dfs -du -s -h /air_quality/output/pig/quality_summary
hdfs dfs -du -s -h /air_quality/logs/flume

# Giữ nguyên cây partition và từng part file; không dùng getmerge.
hdfs dfs -get /air_quality/curated/measurements "$EXPORT/curated/"
hdfs dfs -get /air_quality/reject/hourly "$EXPORT/reject/"
hdfs dfs -get /air_quality/output/pig/quality_summary "$EXPORT/output/pig/"
hdfs dfs -get /air_quality/logs/flume "$EXPORT/logs/"

# Tạo checksum cho toàn bộ gói bàn giao.
cd "$EXPORT"
find curated reject output logs -type f -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS
sha256sum -c SHA256SUMS

echo "TV3_HANDOFF_EXPORT=$EXPORT"
du -sh "$EXPORT"
```

Không dùng `getmerge`: mỗi part file có header CSV riêng; ghép file sẽ tạo header lặp và làm sai dữ liệu. Giữ nguyên `year=YYYY/parameter_code=XXXXX`.

### 3.2 Chuyển gói sang máy TV4

Chuyển nguyên thư mục `N05_TV3_HANDOFF_20261215` sang máy TV4 (ổ cứng ngoài hoặc kênh truyền nội bộ). Không đẩy dữ liệu 38 GB lên GitHub.

Trên máy TV4, đặt thư mục tại ví dụ `D:\N05_TV3_HANDOFF_20261215`. Mở WSL2 và kiểm tra checksum trước khi copy:

```bash
cd /mnt/d/N05_TV3_HANDOFF_20261215
sha256sum -c SHA256SUMS
```

### 3.3 Copy vào Docker named volume

Chạy PowerShell tại gốc repo trên máy TV4:

```powershell
$compose = "07_Hive/docker/docker-compose.yml"
$handoff = "D:\N05_TV3_HANDOFF_20261215"
$cid = docker compose -p n05-tv4 -f $compose ps -q hive4
if (-not $cid) { throw "Hive container is not running" }

docker exec $cid mkdir -p /air_quality/curated /air_quality/reject /air_quality/output/pig /air_quality/logs

docker cp "$handoff\curated\measurements" "$($cid):/air_quality/curated/"
docker cp "$handoff\reject\hourly" "$($cid):/air_quality/reject/"
docker cp "$handoff\output\pig\quality_summary" "$($cid):/air_quality/output/pig/"
docker cp "$handoff\logs\flume" "$($cid):/air_quality/logs/"

# Kiểm tra cấu trúc đã được copy vào container.
docker exec $cid bash -lc "find /air_quality/curated/measurements -type d -name 'parameter_code=*' | wc -l"
docker exec $cid bash -lc "find /air_quality/output/pig/quality_summary -maxdepth 1 -type f -name 'quality_*.csv' | wc -l"
docker exec $cid bash -lc "find /air_quality/logs/flume -maxdepth 1 -type f | wc -l"
```

Kết quả mong đợi: 36 curated partition, 36 quality CSV và 36 Flume log. Reject có thể không có file dữ liệu nếu quality summary xác nhận `reject_rows=0`; không tự tạo dữ liệu giả cho partition rỗng.

### 3.4 Chạy nghiệm thu full

Sau khi staging đủ dữ liệu và ba số đếm trên đúng, chạy:

```powershell
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml exec -T hive4 bash /workspace/07_Hive/docker/run_in_docker.sh --tv3-full
```

Lệnh chạy pipeline Hive đầy đủ, sau đó chạy `07_Hive/queries/07_verify_tv3_full.hql`. Query đối chiếu 36 cặp năm/mã chất, quality summary, số dòng staging/fact theo từng partition, các trường sau cast và sáu bộ Parquet Dashboard. Nếu assertion thất bại, script dừng; không bàn giao cho TV5 trước khi xử lý.

Không chạy `--tv3-sample` để thay thế nghiệm thu full. Không cần chạy lại Pig trên TV3.

## 4. Lấy Parquet để bàn giao TV5

Các file output nằm trong named volume `hive_air_quality`, không tự xuất hiện trong thư mục repo trên host. Copy thư mục dashboard ra máy host:

```powershell
$compose = "07_Hive/docker/docker-compose.yml"
$cid = docker compose -p n05-tv4 -f $compose ps -q hive4
New-Item -ItemType Directory -Force .\11_Results\TV4_DASHBOARD_EXPORT | Out-Null
docker cp "$($cid):/air_quality/output/dashboard" ".\11_Results\TV4_DASHBOARD_EXPORT\"
```

Gói Parquet mẫu đã được đóng gói trong repo tại `11_Results/TV4_DASHBOARD_PM25_2020.zip`. TV5 có thể dùng gói này làm đầu vào mẫu; khi nghiệm thu full phải lấy export vừa tạo từ toàn bộ 36 partition.

## 5. Lưu trữ và dừng dịch vụ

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
