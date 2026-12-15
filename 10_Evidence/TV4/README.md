# TV4 — Minh chứng Hive & Phân tích

Thư mục này lưu mã nguồn, DDL/HiveQL, cấu hình, kết quả mẫu và evidence phục vụ tích hợp Hive. **TV2 là người trực tiếp ghép cấu hình/đầu vào Hive với các phần TV2/TV3 và chạy lượt tích hợp trên máy SUN**; TV4 chịu trách nhiệm phát triển/giải thích DDL, truy vấn, logic phân tích và phối hợp xác nhận kết quả. Các file log mang tên `tv4_full_pipeline` là evidence của pipeline Hive tích hợp, không tự động có nghĩa TV4 là người vận hành trên máy SUN. Các kết quả cũ được giữ để truy vết; phạm vi và kết luận hiện hành được ghi ở đầu tài liệu.

## Kết quả nghiệm thu hiện hành — 15/12/2026

**Run ID:** 20261215T162455Z  
**Phạm vi:** 2023–2025 × sáu mã EPA = 18 partition.  
**Hive:** 4.0.1 trong Docker Compose.

| Chỉ tiêu | Kết quả |
|---|---:|
| Curated partitions | 18/18 |
| Curated part files | 229 |
| Quality CSV | 18 |
| Flume logs | 18 |
| Input rows | 89.363.969 |
| Valid rows | 89.363.969 |
| Reject rows | 0 |
| Duplicate candidates | 0 |
| Reject part files | 0 |

Curated SHA-256 hợp lệ. Reject part files bằng 0 vì không có reject row; không coi đây là thiếu output chất lượng.

### Minh chứng stage

- [Stage manifest](tv3_three_year_stage_20261215T162455Z/stage_manifest.json)
- [Quality summary 18 partition](tv3_three_year_stage_20261215T162455Z/quality_summary.tsv)
- [Log full pipeline TV4](host_runs/tv4_full_pipeline_20261215T162455Z.log)
- [Kiểm tra TV3/TV4](tv3_full_20261215T163138Z/tv3_full_checks.log)
- [Đối chiếu AQI](tv3_full_20261215T163138Z/aqi_comparison.log)

### Sáu bộ Parquet bàn giao TV5

Host export: 11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z/

| View | Part files |
|---|---:|
| dashboard_kpi | 1 |
| dashboard_station_map | 9 |
| dashboard_trend | 1 |
| dashboard_aqi_events | 1 |
| dashboard_data_quality | 1 |
| dashboard_pipeline_status | 1 |
| **Tổng** | **14** |

- Dung lượng export: khoảng 3,6 MB.
- Checksum: 28/28 mục đạt.
- [Export counts](full_export_20261215T162455Z/export_counts.tsv)
- [SHA-256 evidence](full_export_20261215T162455Z/export_sha256.txt)
- [Biên bản bàn giao TV5](../../11_Results/tv4_full_handoff/20261215T162455Z/README.md)

### JDBC và AQI

- aqs_sites: 20.994
- aqs_monitors: 370.090
- daily_aqi_by_county: 1.955.380
- 14.326 sự kiện AQI được đối chiếu với CSV nguồn.

## Giới hạn triển khai phải ghi đúng

Hive log dùng URI file:/air_quality. Docker Compose sử dụng named volume hive_air_quality:/air_quality và không mount NameNode WSL2. Kết quả này chứng minh Hive xử lý dữ liệu đã stage trong Docker volume, **không chứng minh Hive đọc trực tiếp HDFS của TV2/TV3**.

Phạm vi 18 partition là 2023–2025. Dataset nguồn vẫn có 36 ZIP Hourly giai đoạn 2020–2025. Không ghi kết quả này là 36/36 Curated.

## Kết quả lịch sử — giữ để truy vết

### JDBC stage 2 — 15/12/2026

Run 20261215T054254Z kiểm tra ba CSV JDBC, sáu assertion staging/dimension/fact đạt. Phạm vi run này chỉ gồm JDBC và Daily Fact; không dùng nó riêng lẻ để tuyên bố đã nghiệm thu Hourly 18 partition.

- [Biên bản Stage 2](jdbc_stage2_20261215T054254Z/README.md)
- [Log](jdbc_stage2_20261215T054254Z/stage2_execution.log)
- [Source validation](jdbc_stage2_20261215T054254Z/stage2_source_validation.tsv)
- [Counts](jdbc_stage2_20261215T054254Z/stage2_counts.tsv)

### Mẫu PM2.5 2020 — 13/12/2026

Hive đọc 7.528.605 dòng từ gói TV3 mẫu, xuất sáu Parquet; đây là mẫu một thông số/năm, không đại diện phạm vi 18 partition hiện hành.

- [Input validation](tv3_sample_20261213T081241Z/input_validation.txt)
- [Hive run](tv3_sample_20261213T081241Z/hive_run.log)
- [Hive resume/export](tv3_sample_20261213T081241Z/hive_resume.log)
- [Sample checks](tv3_sample_20261213T081241Z/tv3_sample_checks.log)
- [AQI comparison](tv3_sample_20261213T081241Z/aqi_comparison.log)
- [Export counts](tv3_sample_20261213T081241Z/export_counts.tsv)

### JDBC + Daily AQI — 12/12/2026

Run jdbc_aqi_20261212T090759Z nạp ba CSV JDBC và đối chiếu 14.326 sự kiện AQI.

- [Hive log](jdbc_aqi_20261212T090759Z/hive_run.log)
- [Counts](jdbc_aqi_20261212T090759Z/jdbc_aqi_counts.txt)
- [AQI comparison](jdbc_aqi_20261212T090759Z/aqi_comparison.log)

## Việc bổ sung chỉ khi có yêu cầu

1. Capture docker_runtime_versions.txt và filesystem_mode.txt từ đúng container.
2. Capture docker_volume_layout.txt và tv5_export_copy.log nếu chưa có trong host evidence.
3. Chỉ cấu hình HDFS trực tiếp khi nhóm/giảng viên yêu cầu; lưu core-site, fs.defaultFS, kết nối NameNode/DataNode và truy vấn Hive đọc HDFS thật.
