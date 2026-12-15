# 07_Hive — Hive Analytics & Dashboard Data Layer (TV4)

TV4 triển khai Hive 4.0.1 bằng Docker Compose. Tài liệu này mô tả trạng thái đã nghiệm thu ngày 15/12/2026 và cách bàn giao dữ liệu cho TV5.

## 1. Môi trường chuẩn

- Host: Windows + Docker Desktop + Docker Compose v2; lệnh quản trị chạy từ PowerShell tại gốc repo.
- Image: apache/hive:4.0.1.
- Service: hive4; HiveServer2 được expose loopback.
- Named volumes: hive_air_quality:/air_quality, hive_warehouse và hive_metastore.
- Không cần cài Hive/Tez/Java native trên host chỉ để chạy TV4.

## 2. Giới hạn filesystem

Compose hiện không mount core-site.xml, không khai báo NameNode/DataNode và không kết nối tới NameNode WSL2. Log Hive ghi URI file:/air_quality/..., nên dữ liệu nghiệm thu nằm trong Docker named volume.

TV4 stage các gói JDBC và dữ liệu Curated/quality/log đã xác minh vào volume trước khi chạy Hive. Đây **không phải bằng chứng Hive đọc trực tiếp HDFS của TV2/TV3**. Nếu cần Hive-on-HDFS trực tiếp, phải cấu hình fs.defaultFS, mạng và xác minh truy vấn thật từ container trước khi ghi nhận hoàn thành.

## 3. Phạm vi đã nghiệm thu ngày 15/12/2026

Run staging: 20261215T162455Z.

| Hạng mục | Kết quả |
|---|---:|
| Phạm vi Curated | 2023–2025 × 6 mã EPA |
| Curated partition | 18/18 |
| Curated part files | 229 |
| Quality CSV | 18 |
| Flume logs | 18 |
| Input rows | 89.363.969 |
| Valid rows | 89.363.969 |
| Reject rows | 0 |
| Duplicate candidates | 0 |
| Reject part files | 0 |

Đây là **18 partition trong ba năm**, không phải 36 partition 2020–2025. Bộ dữ liệu nguồn TV1 vẫn có 36 ZIP và TV2 vẫn giữ raw đầy đủ trên HDFS; chỉ phạm vi Curated/Hive hiện tại là 18 partition.

Ba bảng JDBC:
- aqs_sites: 20.994 dòng
- aqs_monitors: 370.090 dòng
- daily_aqi_by_county: 1.955.380 dòng

14.326 sự kiện AQI đã được đối chiếu với CSV nguồn. Daily AQI là dữ liệu theo hạt/ngày.

## 4. Sáu bộ Parquet bàn giao TV5

Host export:
11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z/

| View | Part files |
|---|---:|
| dashboard_kpi | 1 |
| dashboard_station_map | 9 |
| dashboard_trend | 1 |
| dashboard_aqi_events | 1 |
| dashboard_data_quality | 1 |
| dashboard_pipeline_status | 1 |
| **Tổng** | **14** |

Dung lượng export khoảng 3,6 MB. File checksum evidence có 28 mục và kết quả kiểm tra 28/28 đạt. Parquet payload không commit lên Git; chuyển thư mục export qua kênh chia sẻ đã thống nhất và xác minh checksum.

Minh chứng:
- [TV4 evidence](../10_Evidence/TV4/README.md)
- [Stage manifest](../10_Evidence/TV4/tv3_three_year_stage_20261215T162455Z/stage_manifest.json)
- [Quality summary](../10_Evidence/TV4/tv3_three_year_stage_20261215T162455Z/quality_summary.tsv)
- [Export counts](../10_Evidence/TV4/full_export_20261215T162455Z/export_counts.tsv)
- [SHA-256 list](../10_Evidence/TV4/full_export_20261215T162455Z/export_sha256.txt)
- [Host handoff](../11_Results/tv4_full_handoff/20261215T162455Z/README.md)

## 5. Cấu trúc mã nguồn

- docker/Dockerfile, docker/docker-compose.yml, docker/run_in_docker.sh: build/start và chạy pipeline trong container.
- ddl/: database, staging, dimension/fact và partition.
- queries/02_trend_analysis.hql, 03_spatial_analysis.hql, 04_aqi_events.hql, 05_data_quality.hql, 06_dashboard_views.hql: phân tích và sáu view.
- queries/07_verify_tv3_sample.hql: kiểm chứng mẫu PM2.5 2020.
- queries/07_verify_tv3_full.hql: kiểm chứng toàn bộ phạm vi TV3 được stage trong manifest của run, hiện là 18 partition 2023–2025; không hiểu chữ full trong tên query là 36 partition.
- queries/08_verify_aqi_events.hql: đối chiếu sự kiện AQI.
- scripts/run_jdbc_aqi.sh, scripts/run_hive.sh, scripts/verify_aqi_local.py: entrypoint và đối chiếu.
- [Dashboard Data Contract](DASHBOARD_DATA_CONTRACT.md): schema sáu view TV4 bàn giao.

## 6. Kiểm tra trạng thái container (không chạy lại pipeline)

Từ PowerShell tại gốc repo:

~~~powershell
docker version
docker compose version
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml ps
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml logs --tail=80 hive4
~~~

Để xem filesystem mode bên trong container:

~~~powershell
docker compose -p n05-tv4 -f 07_Hive/docker/docker-compose.yml exec -T hive4 hadoop getconf -confKey fs.defaultFS
~~~

Không chạy lại runner full chỉ để tạo minh chứng. Chỉ chạy lại khi TV4 xác nhận target, backup và điều kiện không ghi đè. Không dùng docker compose down -v nếu cần giữ named volumes.

## 7. Bàn giao và việc còn lại của TV5

TV4 đã bàn giao sáu view cốt lõi. TV5 cần:
1. Chuyển đủ sáu thư mục Parquet tới máy chạy Dashboard/Airflow.
2. Kiểm tra SHA-256 và đọc schema/row count.
3. Chạy sáu trang Dashboard trên export 18 partition.
4. Xử lý publisher hiện yêu cầu tám view trong khi lần bàn giao này có sáu view cốt lõi. Hai view mở rộng dashboard_trend_detail và dashboard_aqi_daily chưa nằm trong gói này; hoặc đánh dấu optional hoặc tạo export trước khi yêu cầu bắt buộc.
5. Không dùng hdfs dfs -get để lấy Parquet khi chưa chứng minh chúng đã được publish vào HDFS; TV4 hiện lưu trong Docker volume và đã copy ra host.
