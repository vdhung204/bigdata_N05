# 11_Results — Bảng kết quả phân tích & Kiểm thử tổng hợp (TV4)

Thư mục này lưu các bảng kết quả truy vấn kiểm chứng từ Hive (TV4) và bảng tổng hợp kiểm thử toàn nhóm cho Chương 9 (do TV4 tổng hợp từ kết quả chạy thật của TV1–TV5).

## Bàn giao mẫu PM2.5 ngày 13/12/2026\n\nTV4 chạy Hive 4.0.1 bằng Docker Compose. Các đường dẫn `/air_quality/...` của lần nghiệm thu nằm trong named volume Docker `hive_air_quality` (log có URI `file:/air_quality/...`), không phải HDFS của TV2. Gói ZIP dưới đây là bản đã copy/đóng gói để TV5 dùng; nếu cần lấy output gốc phải copy từ container bằng `docker cp` theo [runbook TV4](../07_Hive/docker/README.md).

[TV4_DASHBOARD_PM25_2020.zip](TV4_DASHBOARD_PM25_2020.zip) chứa đủ sáu thư mục Parquet, hợp đồng dữ liệu và bảng số dòng. Phần Hourly và chất lượng dữ liệu bao phủ PM2.5 năm 2020. Bản đồ trạm dùng danh mục JDBC và sự kiện AQI dùng dữ liệu theo ngày giai đoạn 2020–2025. [Số dòng từng bảng](../10_Evidence/TV4/tv3_sample_20261213T081241Z/export_counts.tsv)

## Cấu trúc dự kiến

- `tv4_local_check/`: kết quả kiểm chứng độc lập từ `verify_aqi_local.py` (`aqi_events_reference.csv`, `aqi_sample_5_events_reference.csv`) — **lưu ý không commit các file CSV lớn lên Git**.
- `bang_kiem_thu_tong_hop.md`: bảng tổng hợp kết quả kiểm thử toàn pipeline (Chương 9).
- Các file tổng hợp kết quả truy vấn Hive (đối chiếu 5 truy vấn đại diện, đối chiếu 5 sự kiện AQI mẫu với Daily AQI nguồn, thời gian thực thi từng truy vấn).
