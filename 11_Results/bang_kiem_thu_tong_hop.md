# Bảng tổng hợp kiểm thử toàn pipeline — Chương 9 (Mẫu tổng hợp của TV4)

> TV4 điền cột Hive và tổng hợp thêm kết quả chạy thật từ TV1, TV2, TV3, TV5 theo [03_QUY_TRINH_VIET_VA_TONG_HOP_BAO_CAO_CAP_NHAT.docx](../00_Docs/03_QUY_TRINH_VIET_VA_TONG_HOP_BAO_CAO_CAP_NHAT.docx). Không đánh dấu `Đạt` khi chưa có log/minh chứng thật.

| STT | Công đoạn | Phụ trách | Phạm vi kiểm thử | Tiêu chí nghiệm thu | Kết quả thực tế | Bằng chứng | Trạng thái |
|---|---|---|---|---|---|---|---|
| 1 | Thu thập & kiểm định ZIP | TV1 | 36 ZIP Hourly + 8 ZIP bổ trợ | Đủ 36 ZIP (>1 GB), CRC & header hợp lệ, mẫu PM2.5 2020 khớp 7.528.605 dòng | 36 ZIP (1.397.053.515 B), PM2.5 2020 = 7.528.605 dòng | [sample_88101_2020.log](../10_Evidence/TV1/sample_88101_2020.log) | Đạt (TV1 đã nộp) |
| 2 | Lưu trữ HDFS & MySQL/JDBC | TV2 | 36 Hourly + 8 bổ trợ + 3 bảng JDBC | HDFS `HEALTHY`, 3 bảng MySQL/JDBC khớp 2.346.464 dòng | 48 file HDFS (46.560.634.196 B, `HEALTHY`), JDBC khớp 2.346.464 dòng trên máy TV2; bản portable chưa test cài mới | [tv2_final_validation.txt](../10_Evidence/TV2/tv2_final_validation.txt) | Đạt trên TV2; chờ kiểm thử máy tích hợp |
| 3 | Flume thu thập log | TV3 | `AQ_LOG_SPOOL` → `/air_quality/logs/flume/` | Log JSONL đóng file đẩy được lên HDFS, đúng `run_id` | `[CHỜ TV3]` | `[CHỜ TV3]` | Chưa chạy |
| 4 | Pig làm sạch & tách reject | TV3 | Sample / Full Hourly | `input_rows = valid_rows + reject_rows`, có `quality_summary` | `[CHỜ TV3]` | `[CHỜ TV3]` | Chưa chạy |
| 5 | Hive Dimension & Daily AQI | TV4 | 3 bảng JDBC (20.994 / 370.090 / 1.955.380 dòng) | Khớp số dòng nguồn, không mất số 0 đầu, đối chiếu ≥ 5 sự kiện AQI | `[CHỜ TV4 CHẠY THẬT]` | `[CHỜ 10_Evidence/TV4]` | Đã có DDL/script, chờ chạy trên Hive |
| 6 | Hive Fact Hourly & 6 Views | TV4 | `curated` (sample/full) → `/air_quality/output/dashboard/` | Không trộn đơn vị, không nhân dòng khi JOIN, ≥ 5 truy vấn chạy đạt | `[CHỜ TV3 & TV4]` | `[CHỜ 10_Evidence/TV4]` | Đã có HiveQL, chờ TV3 `curated` |
| 7 | Airflow DAG điều phối | TV5 | End-to-end + 1 test lỗi retry | DAG parse đạt, chạy tuần tự đúng `AQ_RUN_ID`, retry thành công | `[CHỜ TV5]` | `[CHỜ TV5]` | Chưa chạy |
| 8 | Streamlit Dashboard (6 trang) | TV5 | Đọc export `/air_quality/output/dashboard/` | Đủ 6 trang dùng dữ liệu thật, bộ lọc, bản đồ và tải CSV hoạt động | `[CHỜ TV5]` | `[CHỜ TV5]` | Chưa chạy |
