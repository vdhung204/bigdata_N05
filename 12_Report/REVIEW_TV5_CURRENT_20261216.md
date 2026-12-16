# Rà soát hiện trạng TV5 — cập nhật sau kiểm thử 16/12/2026 07:29

**Repository:** vdhung204/bigdata_N05
**Nhánh mã nguồn gốc:** main
**Nhánh tài liệu cập nhật:** docs/current-scope-and-assignments-20261216
**Phương pháp:** đối chiếu mã nguồn, README, manifest, evidence TV2–TV5, trạng thái Git và kết quả kiểm thử Dashboard do TV2 chạy trên máy SUN ngày 16/12/2026. Không tự chạy job dữ liệu mới trên máy người dùng.

## 1. Kết luận

Mã nguồn TV5 đã được tích hợp vào main: Airflow DAG 10 task, preflight/P1 hardening và Streamlit Dashboard sáu trang. Ngày 16/12, TV2 trực tiếp chạy Dashboard trên export TV4 18 partition ở SUN và đạt **11/11 tests PASS trong 14.552 giây**, gồm bài test chuyên biệt render sáu trang và đọc export thật. PR #10 cập nhật UI đã merge vào main bằng commit `aefa03c5efc289f3a9f3c78d42f42159bec9124a`. Theo phân công, TV3/TV4 sở hữu mã nguồn và logic thành phần; **TV2 trực tiếp tiếp nhận, tích hợp và chạy Flume/Pig của TV3 cùng Hive của TV4 trên SUN**. TV5 sở hữu code Airflow/Dashboard; TV2 là integration runner trên SUN, TV5 phối hợp sửa code và xác nhận. TV5 hiện đã đạt kiểm thử tự động Dashboard trên export 18 partition; ảnh UI sau sửa và thao tác CSV thủ công còn cần capture. Airflow live end-to-end và retry Flume thật vẫn chưa nghiệm thu.

## 2. Trạng thái theo hạng mục

| Hạng mục | Hiện trạng | Kết luận |
|---|---|---|
| Airflow DAG | 10 task; scope sample/sample_pm; preflight | Mã nguồn đã tích hợp |
| P1 hardening | Preflight, PM10 sample_pm, HTTPS policy; CI run #12 đạt mock/stub tests | Đã tích hợp; live services vẫn chờ |
| Dashboard | Sáu trang; CSV/Parquet multipart; PyDeck; PR #10 UI fixes đã merge main | 11/11 tests PASS trên export TV4 18 partition tại SUN |
| TV4 data handoff | Sáu view cốt lõi; 14 part files; checksum 28/28 đạt | Đã bàn giao |
| Dashboard trên 18 partition | 11/11 tests PASS trên SUN; test chuyên biệt `test_tv4_full_export_18_partitions_on_all_six_pages` đạt | Đạt kiểm thử tự động; ảnh sau sửa UI và kiểm tra CSV thủ công còn cần capture |
| Publisher | Đã sửa: 6 view cốt lõi bắt buộc + 2 view mở rộng optional; hỗ trợ local host source qua AQ_DASHBOARD_SOURCE_DIR hoặc HDFS fallback | Code fix và unit tests đã bổ sung; publisher local-source copy/checksum trên SUN chưa được ghi nhận trong lượt test Dashboard |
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

Người dùng chạy Python 3.12.3 hệ thống; lần đầu thiếu pandas và tạo venv thất bại do thiếu `ensurepip`. Sau đó đã cài `python3.12-venv`, tạo venv riêng, cài requirements-lock, `pip check` sạch và import probe thành công. Ngày 16/12, TV2 chạy lại bộ test trên SUN với `AQ_DASHBOARD_DATA_DIR` và `AQ_DASHBOARD_FULL_EXPORT_DIR` cùng trỏ tới export TV4 ở workspace TV2. Kết quả mới nhất là **11/11 tests PASS trong 14.552 giây**. Thư mục export tồn tại, `du -sh` trả 3.6M; export counts TV4 ghi 14 Parquet part files.

Các cảnh báo `No runtime found` và `missing ScriptRunContext` phát sinh do Streamlit được gọi trong chế độ unittest/bare mode; chúng không làm test fail. Không dùng `sudo pip`; dependencies chỉ cài trong venv.

## 5. Việc còn lại

1. TV2 mở lại Dashboard từ `main` mới, capture ảnh sáu trang sau sửa UI, kiểm tra bộ lọc thông số/bản đồ và thao tác tải CSV; lưu ảnh và CSV vào evidence.
2. TV2 chạy publisher với `AQ_DASHBOARD_SOURCE_DIR` trên SUN và đối chiếu checksum bundle nếu publisher được dùng trong Airflow; chưa coi unit test publisher là bằng chứng copy local đã chạy thật.
3. TV2 cấu hình preflight và chạy DAG `sample` hoặc `sample_pm` trên dịch vụ thật; TV5 hỗ trợ code, TV3/TV4 hỗ trợ Flume/Pig/Hive. DAG chưa hỗ trợ 18 partition hoặc 36 ZIP.
4. Chạy ca retry Flume bằng agent thật, lưu trạng thái `up_for_retry`, lần chạy lại thành công và log HDFS đúng run ID.
5. TV2 hoàn thiện Chương 9 và ghép bản báo cáo; TV1/TV3/TV4/TV5 xác nhận các chương chuyên môn của mình.

## 6. Điều kiện đóng TV5

- [x] Sáu trang Dashboard đã qua 11/11 kiểm thử tự động trên export TV4 18 partition.
- [x] Publisher contract đã thống nhất sáu view cốt lõi bắt buộc + hai view mở rộng optional ở mức mã nguồn/unit test.
- [ ] Capture ảnh sáu trang sau sửa UI, kiểm tra bộ lọc và tải CSV thủ công.
- [ ] Chạy publisher local source trên SUN và xác minh checksum bundle nếu sử dụng trong Airflow.
- [ ] Airflow DAG parse/preflight đạt trên dịch vụ thật.
- [ ] Có ít nhất một DAG sample/sample_pm live run; không dùng mock.
- [ ] Có ca retry Flume thật, đúng run ID.
- [x] TV4 handoff 18 partition đã có evidence; TV2 xác nhận Dashboard đọc export; TV3/TV4/TV5 vẫn cần review chéo chương chuyên môn.
- [x] Giới hạn scope sample/sample_pm và 18 partition được ghi rõ; không tuyên bố full 36.

## 7. Tài liệu liên quan

- [Hướng dẫn chung và phân công](../00_Docs/01_HUONG_DAN_CHUNG_VA_PHAN_CONG_5_THANH_VIEN_CAP_NHAT_20261216.md)
- [Kế hoạch tích hợp](../00_Docs/02_KE_HOACH_TICH_HOP_VA_NGHIEM_THU_CAP_NHAT_20261216.md)
- [Airflow README](../08_Airflow/README.md)
- [Dashboard README](../09_Dashboard/README.md)
- [TV5 evidence](../10_Evidence/TV5/README.md)
- [P1 hardening](../10_Evidence/TV5/P1_HARDENING_STATUS.md)
- [TV4 handoff](../11_Results/tv4_full_handoff/20261215T162455Z/README.md)
