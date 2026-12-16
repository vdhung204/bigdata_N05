# Báo cáo đồ án Big Data N05 — chỉ mục chương

Bộ chương Markdown là nguồn nội dung hiện hành để rà soát và hợp nhất báo cáo. Các chương chuyên môn do thành viên phụ trách; Chương 9 tổng hợp kết quả tích hợp/vận hành dựa trên evidence. Bản Word/PDF master chưa được phát hành từ bộ chương này.

| Chương | Tệp | Người viết chính | Nội dung |
|---|---|---|---|
| 1 | [Tổng quan](Chuong_01_Tong_quan.md) | TV1 | Bài toán, phạm vi, mục tiêu |
| 2 | [Kiến trúc và công nghệ](Chuong_02_Kien_truc_va_cong_nghe.md) | TV2 | Kiến trúc, HDFS, MySQL, JDBC và công nghệ |
| 3 | [Dữ liệu và kiểm định](Chuong_03_Du_lieu_va_kiem_dinh.md) | TV1 | Dataset, manifest, data dictionary, kiểm định |
| 4 | [HDFS, MySQL và JDBC](Chuong_04_HDFS_MySQL_JDBC.md) | TV2 | Nạp raw, MySQL, JDBC và HDFS |
| 5 | [Flume và Pig](Chuong_05_Flume_Pig.md) | TV3; TV2 bổ sung phần tích hợp SUN | Log, validate, clean, quality và 18 partition |
| 6 | [Hive và phân tích](Chuong_06_Hive_va_phan_tich.md) | TV4; TV2 bổ sung phần tích hợp SUN | Dimension/fact, AQI, Parquet exports |
| 7 | [Điều phối Airflow](Chuong_07_Dieu_phoi_Airflow.md) | TV5 | Chương cần TV5 đồng bộ: DAG hiện hành 5 task kiểm định chỉ đọc handoff 18 partition |
| 8 | [Dashboard](Chuong_08_Dashboard.md) | TV5; TV2 bổ sung kết quả chạy SUN | Sáu trang, export 18 partition, 11/11 test |
| 9 | [Kiểm thử, kết quả và đánh giá](Chuong_09_Kiem_thu_Ket_qua_Danh_gia.md) | TV2 tổng hợp evidence; cả nhóm review | Kết quả tích hợp, test matrix, giới hạn |

## Quy tắc biên tập

- Không gộp 36 ZIP nguồn thành 36 partition Curated; phạm vi Curated/Hive hiện có là 18 partition 2023–2025.
- TV3/TV4/TV5 là chủ sở hữu mã nguồn và logic thành phần; TV2 là người trực tiếp tích hợp/chạy các phần TV3/TV4 và triển khai/chạy TV5 trên SUN.
- Chỉ ghi kết quả có log, số liệu hoặc test tương ứng. Airflow read-only acceptance cho handoff 18 partition đã SUCCESS; ETL end-to-end và retry Flume agent thật chưa được nghiệm thu.
- Ảnh Dashboard trước khi sửa UI không được dùng làm ảnh nghiệm thu sau sửa. Cần capture lại sáu trang và thao tác CSV trước khi phát hành.
- Chương 1–8 cần tác giả chuyên môn xác nhận; riêng Chương 7 cần TV5 cập nhật nội dung DAG 5 task read-only hiện hành. Chương 9 cần cả nhóm review. Sau đó mới ghép Word/PDF master, cập nhật mục lục và danh mục hình/bảng.
