# 11_Results — Bảng kết quả phân tích & Kiểm thử tổng hợp (TV4)

Thư mục này lưu các bảng kết quả truy vấn kiểm chứng từ Hive (TV4) và bảng tổng hợp kiểm thử toàn nhóm cho Chương 9 (do TV4 tổng hợp từ kết quả chạy thật của TV1–TV5).

## Cấu trúc dự kiến

- `tv4_local_check/`: kết quả kiểm chứng độc lập từ `verify_aqi_local.py` (`aqi_events_reference.csv`, `aqi_sample_5_events_reference.csv`) — **lưu ý không commit các file CSV lớn lên Git**.
- `bang_kiem_thu_tong_hop.md`: bảng tổng hợp kết quả kiểm thử toàn pipeline (Chương 9).
- Các file tổng hợp kết quả truy vấn Hive (đối chiếu 5 truy vấn đại diện, đối chiếu 5 sự kiện AQI mẫu với Daily AQI nguồn, thời gian thực thi từng truy vấn).
