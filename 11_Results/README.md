# 11_Results — Kết quả phân tích và kiểm thử

Thư mục lưu kết quả Hive, export Parquet, bảng kiểm thử tổng hợp và các báo cáo đối chiếu dùng cho Chương 9. TV3/TV4 cung cấp mã nguồn, cấu hình và lượt chạy mẫu của thành phần; TV2 là người trực tiếp ghép và chạy lượt tích hợp TV3/TV4 trên máy SUN. TV2 quản lý evidence vận hành tích hợp; TV3/TV4 xác nhận logic và kết quả chuyên môn.

## Kết quả Hive/Parquet của lượt tích hợp TV2 trên SUN — 15/12/2026

TV4 cung cấp DDL/HiveQL, cấu hình và Data Contract. TV2 trực tiếp tích hợp và chạy Hive trên SUN; sáu view dưới đây là kết quả export của lượt tích hợp, sau đó được bàn giao cho TV5.

- Run ID: 20261215T162455Z
- Phạm vi: 18 partition (2023–2025 × sáu mã EPA), không phải 36 partition 2020–2025.
- Hive runtime: Apache Hive 4.0.1 trong Docker Compose.
- Host export: TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z/
- Evidence: ../10_Evidence/TV4/full_export_20261215T162455Z/

Sáu thư mục Parquet cốt lõi:
dashboard_kpi, dashboard_station_map, dashboard_trend, dashboard_aqi_events, dashboard_data_quality, dashboard_pipeline_status.

Tổng 14 part files; station map có 9 part files. Checksum 28/28 mục đạt. Parquet payload không commit lên GitHub; TV5 nhận từ thư mục host hoặc kênh chia sẻ đã thống nhất và phải kiểm tra checksum.

[Biên bản handoff TV4 → TV5](tv4_full_handoff/20261215T162455Z/README.md)

## Kết quả lịch sử — mẫu PM2.5 2020

[TV4_DASHBOARD_PM25_2020.zip](TV4_DASHBOARD_PM25_2020.zip) là gói mẫu lịch sử đã dùng trong kiểm thử Dashboard ngày 13/12. Phạm vi Hourly/quality của gói này là PM2.5 năm 2020; không dùng số liệu mẫu để thay thế kết quả 18 partition mới.

Số liệu mẫu và ảnh Dashboard được lưu tại:
- ../10_Evidence/TV4/tv3_sample_20261213T081241Z/
- ../10_Evidence/TV5/dashboard_tv4_pm25_2020/

## Cấu trúc kết quả

- bang_kiem_thu_tong_hop.md: bảng kiểm thử toàn nhóm/Chương 9; phải ghi rõ phạm vi và evidence.
- tv4_local_check/: kết quả đối chiếu AQI độc lập; không commit CSV lớn ngoài quy định.
- TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z/: thư mục export host dùng để tích hợp TV5; Parquet payload không được commit lên Git.
- tv4_full_handoff/20261215T162455Z/: biên bản handoff, run ID và danh sách sáu view.

## Quy tắc sử dụng

1. Không ghi 18 partition thành 36 partition.
2. Không ghi Hive-on-HDFS; Hive hiện dùng Docker named volume với URI file:/air_quality.
3. Không ghi Airflow đã điều phối full 18 partition; DAG hiện chỉ có sample/sample_pm.
4. Phân biệt minh chứng mẫu PM2.5 2020 với export mới 18 partition.
5. Không đưa dữ liệu Parquet/raw lớn, secret hoặc token lên Git.
