# Rà soát hiện trạng TV5 — 16/12/2026

**Repository:** vdhung204/bigdata_N05  
**Nhánh mã nguồn gốc:** main  
**Nhánh tài liệu cập nhật:** docs/current-scope-and-assignments-20261216  
**Phương pháp:** đối chiếu mã nguồn, README, manifest, evidence TV2–TV5 và trạng thái Git; bổ sung thông tin người dùng xác nhận về phân công thực thi trên máy SUN. Không tự chạy job dữ liệu mới trên máy người dùng.

## 1. Kết luận

Mã nguồn TV5 đã được tích hợp vào main: Airflow DAG 10 task, preflight/P1 hardening và Streamlit Dashboard sáu trang. TV4 đã bàn giao export mới cho 18 partition. Theo phân công thực tế, TV3/TV4 chuẩn bị mã nguồn/cấu hình và các lượt chạy mẫu; **TV2 là người trực tiếp tiếp nhận, tích hợp và chạy phần Flume/Pig của TV3 cùng Hive của TV4 trên máy SUN**. TV5 tiếp tục là chủ trì code Airflow/Dashboard; TV2 sẽ triển khai và chạy tích hợp trên SUN, TV5 phối hợp xử lý code và xác nhận. TV5 **chưa hoàn tất nghiệm thu tích hợp** vì chưa có evidence Dashboard chạy trên export mới và chưa có Airflow live end-to-end với các dịch vụ thật.

## 2. Trạng thái theo hạng mục

| Hạng mục | Hiện trạng | Kết luận |
|---|---|---|
| Airflow DAG | 10 task; scope sample/sample_pm; preflight | Mã nguồn đã tích hợp |
| P1 hardening | Preflight, PM10 sample_pm, HTTPS policy; CI run #12 đạt mock/stub tests | Đã tích hợp; live services vẫn chờ |
| Dashboard | Sáu trang; CSV/Parquet multipart; PyDeck | Mã nguồn có |
| TV4 data handoff | Sáu view cốt lõi; 14 part files; checksum 28/28 đạt | Đã bàn giao |
| Dashboard trên 18 partition | Chưa có ảnh/log mới | Chưa nghiệm thu |
| Publisher | Đã sửa: 6 view cốt lõi bắt buộc + 2 view mở rộng optional; hỗ trợ local host source qua AQ_DASHBOARD_SOURCE_DIR hoặc HDFS fallback | Code fix và unit tests đã bổ sung; cần chạy test trên SUN |
| Filesystem source | Publisher hỗ trợ AQ_DASHBOARD_SOURCE_DIR để copy từ host export; HDFS vẫn là fallback khi không đặt biến | Đã có cơ chế; cần chạy thật trên SUN và xác minh checksum |
| Tích hợp TV3/TV4 trên SUN | TV2 trực tiếp ghép và chạy các phần Flume/Pig/Hive trên máy SUN; TV3/TV4 cung cấp mã nguồn, cấu hình và lượt chạy mẫu, phối hợp xác nhận | TV2 là integration runner; TV3/TV4 vẫn là chủ sở hữu thành phần |
| Airflow live E2E | Chưa có run thật toàn tuyến do TV2 vận hành trên SUN | Chưa nghiệm thu |
| Flume retry thật | Các ca trước dùng JSONL/mock | Chưa nghiệm thu |

## 3. Dữ liệu TV4 cần dùng cho kiểm thử

Run ID: 20261215T162455Z  
Phạm vi: 2023–2025 × sáu mã EPA = 18 partition.  
Input/valid: 89.363.969. Reject: 0. Duplicate candidates: 0.  
Curated part files: 229. Quality CSV: 18. Flume logs: 18.  
Host export: 11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z/

Sáu view:
- dashboard_kpi
- dashboard_station_map
- dashboard_trend
- dashboard_aqi_events
- dashboard_data_quality
- dashboard_pipeline_status

Hive 4.0.1 dùng Docker named volume, URI file:/air_quality. Không tuyên bố Parquet có sẵn trên HDFS.

## 4. Lỗi môi trường được phát hiện trên máy TV2 ngày 16/12

Người dùng chạy Python 3.12.3 hệ thống. Lần đầu schema probe/unit tests dừng vì thiếu pandas; lần tạo venv dở dang thất bại do thiếu ensurepip. Sau đó đã cài `python3.12-venv`, tạo lại venv riêng, cài requirements-lock, `pip check` sạch và import probe thành công. Bộ 9 test hiện có chạy `OK` trong 12.472 giây.

**Không diễn giải quá kết quả:** các test hiện hữu dùng fixture và gói PM2.5 2020 cũ; dù AQ_DASHBOARD_DATA_DIR được đặt tới export 18 partition, setUp thay nó bằng thư mục tạm. Bài test chuyên biệt đọc export 18 partition đã được bổ sung nhưng cần chạy với AQ_DASHBOARD_FULL_EXPORT_DIR. Không dùng `sudo pip`; dependencies chỉ cài trong venv.

## 5. Việc cần TV5 thực hiện

1. TV2 cài `python3.12-venv`, tạo venv Dashboard trên SUN và cài requirements-lock; TV5 hỗ trợ nếu lỗi dependency.
2. TV2 chạy kiểm tra sáu Parquet trên SUN; TV5 xác nhận data-access code; TV4 xác nhận schema/row counts và ý nghĩa số liệu.
3. Publisher đã sửa theo quy tắc sáu view bắt buộc + hai view mở rộng optional; TV2 chạy unit tests publisher và local source trên SUN.
4. Publisher đã hỗ trợ AQ_DASHBOARD_SOURCE_DIR để copy Parquet từ Docker host export; TV2 chạy thật, kiểm tra checksum và xác nhận nguồn export.
5. TV2 chạy test_tv4_full_export_18_partitions_on_all_six_pages trên SUN, sau đó chụp sáu trang Dashboard, filter và CSV download; TV5 hỗ trợ xác nhận hành vi.
6. TV5 hoàn thiện DAG; TV2 cấu hình preflight và chạy Airflow sample/sample_pm trên SUN bằng dịch vụ thật, lưu Graph/Grid, task logs và run ID.
7. TV2 vận hành ca retry bằng Flume agent thật; TV3 hỗ trợ agent/spool, TV5 cấu hình retry policy.
8. TV2 cập nhật evidence tích hợp và báo cáo Chương 9; TV5 cập nhật Chương 7–8 theo kết quả đã xác nhận.

## 6. Điều kiện đóng TV5

- Sáu trang Dashboard đọc đúng export mới; số liệu/filters/download được đối chiếu.
- Publisher chấp nhận sáu view bắt buộc, kiểm tra optional nếu có.
- Local source đã được chạy thật và checksum được xác nhận.
- Airflow DAG parse không lỗi, preflight đạt trên dịch vụ thật.
- Có ít nhất một DAG sample/sample_pm live run; không dùng mock.
- Có ca retry Flume thật, đúng run ID.
- TV4 xác nhận số liệu Hive; TV3 xác nhận handoff Curated/log; TV2 xác nhận HDFS/JDBC.
- Giới hạn scope sample/sample_pm và 18 partition được ghi rõ; không tuyên bố full 36.

## 7. Tài liệu liên quan

- [Hướng dẫn chung và phân công](../00_Docs/01_HUONG_DAN_CHUNG_VA_PHAN_CONG_5_THANH_VIEN_CAP_NHAT_20261216.md)
- [Kế hoạch tích hợp](../00_Docs/02_KE_HOACH_TICH_HOP_VA_NGHIEM_THU_CAP_NHAT_20261216.md)
- [Airflow README](../08_Airflow/README.md)
- [Dashboard README](../09_Dashboard/README.md)
- [TV5 evidence](../10_Evidence/TV5/README.md)
- [P1 hardening](../10_Evidence/TV5/P1_HARDENING_STATUS.md)
- [TV4 handoff](../11_Results/tv4_full_handoff/20261215T162455Z/README.md)
