# Big Data N05 — Pipeline quan trắc chất lượng không khí EPA AQS

Đồ án Big Data của Nhóm 05 xây dựng pipeline xử lý dữ liệu quan trắc chất lượng không khí US EPA AQS: kiểm định dataset, lưu trữ bằng Hadoop, nạp dữ liệu quan hệ bằng Java JDBC, thu thập log bằng Flume, làm sạch bằng Pig, phân tích bằng Hive, điều phối bằng Airflow và hiển thị bằng Streamlit.

**Trạng thái cập nhật 16/12/2026**

- Dataset nguồn: 36 ZIP Hourly, 2020–2025, sáu mã EPA; manifest TV1 ghi 1.397.053.515 byte.
- TV2 đã nạp 36 Hourly raw lên HDFS, 8 CSV bổ trợ và 3 bảng MySQL/JDBC. TV2 cũng là đầu mối tích hợp/vận hành trên máy SUN: trực tiếp tiếp nhận, ghép, cấu hình và chạy các phần Flume/Pig của TV3 cùng Hive của TV4; TV3/TV4 cung cấp mã nguồn, cấu hình và lượt chạy mẫu, phối hợp xác nhận kết quả. Giai đoạn kế tiếp TV2 tiếp tục tích hợp và chạy Airflow/Dashboard của TV5 trên SUN, với TV5 hỗ trợ code và review.
- Phạm vi Curated/Hive đã nghiệm thu: **18/18 partition**, 2023–2025 × sáu mã EPA; 89.363.969 input/valid, 0 reject, 0 duplicate candidates.
- TV4 cung cấp DDL/HiveQL, cấu hình và hợp đồng dữ liệu; TV2 tích hợp/chạy Hive trên SUN và tạo sáu bộ Parquet cốt lõi để bàn giao tiếp cho TV5; 14 part files, 28/28 mục checksum đạt. Run ID: 20261215T162455Z.
- TV5 phát triển Airflow/Dashboard; Dashboard Streamlit có sáu trang. Ngày 16/12, TV2 chạy Dashboard trên export TV4 18 partition tại SUN: **11/11 test PASS**; PR #10 sửa giao diện đã merge main (commit `aefa03c`). Sau đó, DAG `epa_air_quality_pipeline` trên `main` được chuyển thành DAG nghiệm thu chỉ đọc gồm **5 task**. Lượt `manual__tv5_final_acceptance_20261216T044502Z` đạt **SUCCESS**, kiểm định 18 partition, 89.363.969 input/valid rows, 0 reject, 0 duplicate candidates; bốn kiểm định HDFS/Hive/Dashboard/Flume và task publish evidence đều SUCCESS. DAG chỉ đọc các artefact đã có, không chạy ingestion, JDBC import, Flume agent, Pig, Hive writes hoặc Dashboard export; vì vậy đây không phải Airflow ETL end-to-end. Ảnh UI sau sửa và kiểm tra CSV thủ công vẫn cần capture; retry Flume agent thật chưa nghiệm thu.
- Hive 4.0.1 đang chạy trong Docker Compose; URI file:/air_quality cho thấy dữ liệu nằm trong Docker named volume. Chưa chứng minh Hive đọc trực tiếp HDFS TV2/TV3.

> **Không nhầm hai phạm vi:** 36 ZIP là bộ dữ liệu nguồn; 18 partition là phạm vi Curated/Hive đã xử lý và nghiệm thu. Không ghi 36/36 Curated hoặc Airflow full đã hoàn thành.
>
> **Không nhầm vai trò:** TV3/TV4 phát triển thành phần và chạy mẫu; TV2 chịu trách nhiệm tích hợp, cấu hình và chạy các thành phần TV3/TV4 trên máy SUN. TV5 phát triển Airflow/Dashboard; TV2 đã trực tiếp chạy Dashboard trên export TV4 18 partition và tiếp tục là đầu mối triển khai/chạy Airflow trên SUN cùng TV5.

## Dataset

Sáu thông số EPA:

| Thông số | Mã |
|---|---|
| Ozone (O₃) | 44201 |
| SO₂ | 42401 |
| CO | 42101 |
| NO₂ | 42602 |
| PM2.5 | 88101 |
| PM10 | 81102 |

Nguồn: [EPA AirData download files](https://aqs.epa.gov/aqsweb/airdata/download_files.html).

## Kiến trúc

~~~text
EPA AirData
  └─ TV1: 36 ZIP + manifest + data dictionary
       └─ TV2: HDFS raw + MySQL → Java JDBC → HDFS JDBC
            └─ TV3: Flume logs + Pig → curated / reject / quality
                 └─ TV4: Hive 4.0.1 Docker → 18 partitions → 6 Parquet views
                      └─ TV5: Streamlit Dashboard (6 pages)

Airflow DAG on main: 5-task read-only acceptance for the existing 18-partition handoff; not an ETL execution DAG.
~~~

Lưu ý: TV4 stage dữ liệu vào Docker named volume; hiện chưa mount NameNode WSL2. Không mô tả đây là Hive-on-HDFS nếu chưa có log kiểm thử trực tiếp.

## Công nghệ và môi trường

| Thành phần | Công nghệ |
|---|---|
| HDFS | Hadoop 3.3.6, Ubuntu/WSL2 |
| Metadata | MySQL 8.0.46 |
| Nạp dữ liệu quan hệ | Java 8 + MySQL Connector/J 8.0.33; không triển khai Sqoop |
| Log | Flume 1.11.0 |
| ETL | Pig 0.18.0 |
| Analytics | Hive 4.0.1 trong Docker Compose |
| Orchestration | Apache Airflow 3.4.0, DAG 5 task kiểm định chỉ đọc handoff 18 partition |
| Dashboard | Streamlit, Plotly, PyDeck |
| Python | Dùng venv riêng; Airflow dùng Python 3.11 constraints; Dashboard dùng requirements-lock |

Nếu Oozie/Sqoop là yêu cầu bắt buộc trong đề bài gốc, cần lưu xác nhận của giảng viên về phương án Airflow/Java JDBC thay thế.

## Phân công

| TV | Người phụ trách | Mảng | Chương |
|---|---|---|---|
| TV1 | Vương Đức Hùng | Dataset, manifest, data dictionary, kiểm định | 1, 3 |
| TV2 | Trần Thái Dương | HDFS, MySQL, Java JDBC; tích hợp/chạy TV3–TV4 trên SUN; tiếp tục tích hợp TV5 và ghép báo cáo | 2, 4, tích hợp 9 |
| TV3 | Lê Thị Quỳnh Anh | Flume, log, Pig, curated/reject | 5 |
| TV4 | Đoàn Tiến Đạt | Hive, analytics, AQI, Data Contract, bảng kiểm thử | 6 |
| TV5 | Nguyễn Duy Biền | Airflow, Dashboard, demo | 7, 8 |

## Việc còn lại

1. TV2 mở lại Dashboard từ `main` mới, chụp sáu trang sau sửa UI, kiểm tra bộ lọc thông số/bản đồ và tải CSV; lưu ảnh cùng CSV vào evidence.
2. TV2 chạy publisher với `AQ_DASHBOARD_SOURCE_DIR` trên SUN và đối chiếu checksum bundle nếu publisher được dùng trong Airflow; test publisher hiện tại không thay thế lần copy local thực tế.
3. DAG Airflow hiện hành chỉ kiểm định chỉ đọc handoff 18 partition. Nếu học phần yêu cầu Airflow thực thi ETL, nhóm cần thiết kế và nghiệm thu DAG execution riêng; không diễn giải lượt read-only acceptance thành chạy sample/full pipeline.
4. Chạy ca retry Flume bằng agent thật, lưu `up_for_retry`, lần chạy lại thành công và log HDFS đúng run ID; lượt Airflow read-only hiện tại chưa kiểm thử retry agent.
5. Chương 2, 7, 8 và 9 đã cập nhật theo kiến trúc và kết quả nghiệm thu; TV2 tổng hợp bản báo cáo sau khi rà soát; các tác giả TV1/TV3/TV4/TV5 xác nhận chương chuyên môn, cả nhóm review chéo.

## Tài liệu điều hành hiện hành

- [Hướng dẫn chung và phân công 5 thành viên — cập nhật 16/12](00_Docs/01_HUONG_DAN_CHUNG_VA_PHAN_CONG_5_THANH_VIEN_CAP_NHAT_20261216.md)
- [Kế hoạch tích hợp và nghiệm thu — cập nhật 16/12](00_Docs/02_KE_HOACH_TICH_HOP_VA_NGHIEM_THU_CAP_NHAT_20261216.md)
- [Quy trình viết và tổng hợp báo cáo — cập nhật 16/12](00_Docs/03_QUY_TRINH_VIET_VA_TONG_HOP_BAO_CAO_CAP_NHAT_20261216.md)
- [Data Contract](00_Docs/DATA_CONTRACT.md)
- [Dataset TV1](README_dataset.md)
- [Storage TV2](README_storage.md)
- [Processing TV3](README_processing.md)
- [Hive TV4](07_Hive/README.md)
- [Airflow TV5](08_Airflow/README.md)
- [Dashboard TV5](09_Dashboard/README.md)
- [Evidence TV4](10_Evidence/TV4/README.md)
- [Evidence TV5](10_Evidence/TV5/README.md)
- [Báo cáo — chỉ mục chương 1–9](12_Report/README.md)
- [Chương 9 — Kiểm thử, kết quả và đánh giá](12_Report/Chuong_09_Kiem_thu_Ket_qua_Danh_gia.md)
- [Rà soát TV5 hiện hành 16/12](12_Report/REVIEW_TV5_CURRENT_20261216.md)

Các file Word/Excel cập nhật trước ngày 16/12 vẫn được giữ làm bản lịch sử; ba tài liệu Markdown trên là nguồn điều hành mới nhất cho phạm vi và kế hoạch hiện tại.
