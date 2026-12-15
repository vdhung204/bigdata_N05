# 07_Hive — Hive Analytics & Dashboard Data Layer (TV4)

Thư mục này chứa DDL, HiveQL, script chạy, kiểm chứng và hợp đồng dữ liệu TV4 → TV5. **Môi trường chuẩn đã được TV4 kiểm chứng là Hive 4.0.1 chạy bằng Docker Compose**, không phải Hive cài native trên WSL2.

## 1. Môi trường chuẩn của TV4

- Host: Windows + Docker Desktop + Docker Compose v2; chạy lệnh từ PowerShell tại gốc repo.
- Image: `apache/hive:4.0.1`; Dockerfile của project bổ sung Python 3.11 cho script kiểm chứng.
- Service: `hive4`; HiveServer2 được expose loopback ở cổng `10000` (UI/metrics cổng `10002`).
- Named volumes: `hive_air_quality:/air_quality`, `hive_warehouse` và `hive_metastore`.
- `HIVE_BEELINE_URL` dùng cấu hình Tez sorter `LEGACY` và giới hạn reducer theo Compose hiện tại.

Không cần cài Hive/Tez/Java native trên host chỉ để chạy phần TV4. Không dùng bản Hive native trên WSL2 của TV2 làm môi trường triển khai chuẩn.

## 2. Giới hạn lưu trữ cần ghi đúng

Compose hiện chỉ khai báo service Hive và các named volume; không mount `core-site.xml`, không khai báo NameNode/DataNode và không cấu hình kết nối tới NameNode WSL2. Log Hive ghi URI `file:/air_quality/...`, nên dữ liệu của lần nghiệm thu đang nằm trong filesystem/volume Docker.

Vì vậy, TV4 chuyển các gói JDBC và curated/quality/log đã xác minh vào volume Docker rồi mới chạy Hive. Đây **chưa phải bằng chứng Hive đọc trực tiếp HDFS của TV2/TV3**. Nếu giảng viên yêu cầu Hive-on-HDFS trực tiếp, đó là một hạng mục tích hợp riêng cần cấu hình và kiểm thử; không được tự ghi là đã hoàn thành.

## 3. Trạng thái đã có minh chứng (12–13/12/2026)

| Hạng mục | Kết quả đã kiểm chứng |
|---|---|
| JDBC + Daily AQI | 20.994 site, 370.090 monitor, 1.955.380 Daily AQI; 14.326 sự kiện AQI đối chiếu khớp CSV nguồn |
| Curated PM2.5 2020 | 20 tệp bàn giao được kiểm SHA-256; staging và fact đều 7.528.605 dòng; 0 reject |
| Phân tích mẫu | 5.484 dòng xu hướng; 20.987 trạm có tọa độ; sáu bộ Parquet đã xuất |
| Phạm vi | Chỉ là JDBC + Daily AQI và mẫu PM2.5 năm 2020; chưa đại diện full 36 tệp |

Minh chứng chi tiết: [10_Evidence/TV4](../10_Evidence/TV4/README.md). Gói Parquet mẫu đã đóng gói: [TV4_DASHBOARD_PM25_2020.zip](../11_Results/TV4_DASHBOARD_PM25_2020.zip).

## 4. Cấu trúc mã nguồn

- `docker/Dockerfile`, `docker/docker-compose.yml`, `docker/run_in_docker.sh`: build, start và chạy pipeline trong container.
- `ddl/01_create_tables.hql`, `ddl/02_load_jdbc_tables.hql`: database, staging, dimension/fact và partition.
- `queries/02_trend_analysis.hql`, `03_spatial_analysis.hql`, `04_aqi_events.hql`, `05_data_quality.hql`, `06_dashboard_views.hql`: truy vấn và sáu view Dashboard.
- `queries/07_verify_tv3_sample.hql`: kiểm chứng mẫu PM2.5 năm 2020.
- `queries/07_verify_tv3_full.hql`: kiểm chứng full 36 partition theo quality summary, đối chiếu từng partition giữa staging/fact, và kiểm tra sáu bộ export.
- `queries/08_verify_aqi_events.hql`: dữ liệu sự kiện AQI phục vụ đối chiếu độc lập.
- `scripts/run_jdbc_aqi.sh`, `scripts/run_hive.sh`, `scripts/verify_aqi_local.py`: entrypoint và đối chiếu độc lập.
- [Dashboard Data Contract](DASHBOARD_DATA_CONTRACT.md): schema sáu view và quy tắc bàn giao TV5.

## 5. Chạy theo cách TV4 đã nghiệm thu

Đặt thư mục `n05_jdbc_input` **cạnh thư mục repo** (không đặt bên trong repo). Thư mục phải có ba CSV JDBC và file `SHA256SUMS`. Compose mount thư mục này ở chế độ read-only; `run_in_docker.sh` kiểm checksum bên trong container.

```powershell
docker version
docker compose version
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml up -d --build
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml logs --tail=80 hive4

# Nạp JDBC, chạy DDL, Daily AQI và kiểm chứng
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml exec -T hive4 bash /workspace/07_Hive/docker/run_in_docker.sh
```

### Chạy mẫu TV3

Chỉ dùng khi volume Docker mới được stage đúng mẫu PM2.5 2020:

```powershell
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml exec -T hive4 bash /workspace/07_Hive/docker/run_in_docker.sh --tv3-sample
```

### Triển khai full TV4 (khuyến nghị)

Sau khi TV3 đã xử lý đủ 36 partition trên HDFS của WSL2, không cần tự chép từng thư mục vào Docker. Dùng runner tự động:

```bash
git fetch origin
git switch --track origin/feat/tv3-full-hive-verification-20261215
git pull --ff-only
bash 07_Hive/docker/run_tv4_pipeline_and_push.sh
```

Runner stream dữ liệu từ HDFS sang Docker volume, xác minh 36 partition/36 quality CSV/36 Flume log và SHA-256, giữ lại bản mẫu cũ trong thư mục backup, sau đó chạy full Hive analytics. Chế độ full tái sử dụng JDBC dimensions và Daily AQI fact đã nạp, không import lại ba CSV. Cuối pipeline, sáu bộ Parquet được copy ra host để bàn giao TV5; log, checksum và báo cáo nhỏ được push lên GitHub, không push Parquet dung lượng lớn.

Runbook chi tiết: [TV4_FULL_DEPLOYMENT.md](docker/TV4_FULL_DEPLOYMENT.md).

Không dùng `docker compose down -v` nếu muốn giữ dữ liệu, vì lệnh đó xóa named volumes. Xem [runbook Docker chi tiết](docker/README.md) để chuyển dữ liệu TV3 vào volume và copy Parquet ra host cho TV5.
