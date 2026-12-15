# Rà soát hiện trạng TV5 — 16/12/2026

**Repository:** vdhung204/bigdata_N05  
**Nhánh mã nguồn gốc:** main  
**Nhánh tài liệu cập nhật:** docs/current-scope-and-assignments-20261216  
**Phương pháp:** đối chiếu mã nguồn, README, manifest, evidence TV4/TV5 và trạng thái Git; không chạy job nặng trên máy người dùng.

## 1. Kết luận

Mã nguồn TV5 đã được tích hợp vào main: Airflow DAG 10 task, preflight/P1 hardening và Streamlit Dashboard sáu trang. TV4 đã bàn giao export mới cho 18 partition. Tuy nhiên, TV5 **chưa hoàn tất nghiệm thu tích hợp** vì chưa có evidence Dashboard chạy trên export mới và chưa có Airflow live end-to-end với các dịch vụ thật.

## 2. Trạng thái theo hạng mục

| Hạng mục | Hiện trạng | Kết luận |
|---|---|---|
| Airflow DAG | 10 task; scope sample/sample_pm; preflight | Mã nguồn đã tích hợp |
| P1 hardening | Preflight, PM10 sample_pm, HTTPS policy; CI run #12 đạt mock/stub tests | Đã tích hợp; live services vẫn chờ |
| Dashboard | Sáu trang; CSV/Parquet multipart; PyDeck | Mã nguồn có |
| TV4 data handoff | Sáu view cốt lõi; 14 part files; checksum 28/28 đạt | Đã bàn giao |
| Dashboard trên 18 partition | Chưa có ảnh/log mới | Chưa nghiệm thu |
| Publisher | Code yêu cầu 8 view; TV4 handoff có 6 view | Contract mismatch cần sửa |
| Filesystem source | Publisher mặc định dùng HDFS dfs -get; TV4 export hiện từ Docker named volume/host | Chưa khớp; cần chốt copy/host path |
| Airflow live E2E | Chưa có run thật toàn tuyến | Chưa nghiệm thu |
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

Người dùng chạy Python 3.12.3 hệ thống. Cả schema probe và unittest đều dừng ở ModuleNotFoundError: No module named pandas. Do đó:
- Parquet chưa được đọc.
- Unit tests chưa thực thi.
- Chưa có căn cứ kết luận code hoặc Parquet bị lỗi.
- Hướng xử lý là tạo venv riêng trong 09_Dashboard, cài 09_Dashboard/requirements-lock.txt, chạy pip check/import probe rồi mới chạy lại schema/unit tests.

Không cài pandas vào Python hệ thống bằng sudo.

## 5. Việc cần TV5 thực hiện

1. Tạo venv Dashboard và cài requirements-lock.
2. Đọc đủ sáu Parquet, báo schema/row counts; xác nhận chín part files của station map.
3. Sửa publisher theo quy tắc sáu view bắt buộc + hai view mở rộng optional, hoặc bổ sung hai export trước khi yêu cầu bắt buộc.
4. Chốt cơ chế copy Parquet từ Docker host/volume tới Airflow worker và kiểm tra checksum.
5. Chạy sáu trang Dashboard trên export 18 partition; lưu ảnh, filter tests và CSV download.
6. Chạy Airflow sample/sample_pm trên máy tích hợp có dịch vụ thật; lưu Graph/Grid, task logs và run ID.
7. Thử retry bằng Flume agent thật; không dùng JSONL mô phỏng thay evidence.
8. Cập nhật báo cáo Chương 7–8 và bảng kiểm thử sau khi có kết quả.

## 6. Điều kiện đóng TV5

- Sáu trang Dashboard đọc đúng export mới; số liệu/filters/download được đối chiếu.
- Publisher không fail vì thiếu hai view optional.
- Cơ chế chuyển file và checksum được ghi rõ.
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
