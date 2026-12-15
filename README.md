# Big Data N05 — Pipeline quan trắc chất lượng không khí EPA AQS

Đồ án môn Big Data của Nhóm 05 xây dựng pipeline xử lý dữ liệu quan trắc chất lượng không khí theo giờ của US EPA giai đoạn **2020–2025**. Nhóm sẽ kiểm định dữ liệu đầu vào, lưu trữ và làm sạch trên Hadoop, phân tích bằng Hive và hiển thị kết quả trên dashboard.

**Trạng thái cập nhật 16/12/2026:** Nhánh `main` đã hợp nhất mã nguồn và tài liệu của TV1–TV5. TV4 chạy Hive 4.0.1 bằng Docker Compose và nghiệm thu **18/18 partition trong 3 năm**, với **89.363.969 dòng fact**, 0 reject, 0 duplicate candidates, 6 bộ Parquet Dashboard và 14.326 sự kiện AQI được đối chiếu độc lập. Phạm vi này **chưa phải toàn bộ 36 tệp Hourly giai đoạn 2020–2025**. TV5 đã đưa Airflow DAG 10 task và Streamlit Dashboard 6 trang vào `main`; Dashboard đã được kiểm thử với gói mẫu PM2.5 năm 2020 và các ca bổ sung PM10/Daily AQI, nhưng chưa có bằng chứng kiểm thử giao diện trên export TV4 mới gồm 18 partition. Airflow đã qua kiểm thử mã nguồn/mock; chưa nghiệm thu end-to-end với toàn bộ dịch vụ thật. TV4 hiện đọc/ghi trên named volume Docker tại `/air_quality` (URI `file:/air_quality`), chưa chứng minh Hive kết nối trực tiếp HDFS của TV2/TV3.

## Dữ liệu

Bộ dữ liệu chính gồm **36 tệp ZIP** theo mẫu `hourly_<parameter_code>_<year>.zip`, tương ứng với sáu thông số trong sáu năm. Mỗi tệp chứa dữ liệu CSV có header. [Danh mục tải dữ liệu AirData của US EPA](https://aqs.epa.gov/aqsweb/airdata/download_files.html)

| Thông số | Mã EPA |
| --- | --- |
| Ozone (O₃) | `44201` |
| Lưu huỳnh dioxide (SO₂) | `42401` |
| Carbon monoxide (CO) | `42101` |
| Nitơ dioxide (NO₂) | `42602` |
| PM2.5 | `88101` |
| PM10 | `81102` |

TV1 lập `manifest_hourly.csv` với tên tệp, nguồn, dung lượng thực tế theo byte, SHA-256, ngày tải nếu có và trạng thái kiểm định. Tổng dung lượng ZIP của 36 tệp hourly phải **trên 1 GB**. Nhóm quản lý Site Listing, Monitor Listing và Daily Summary/AQI theo danh mục riêng và loại chúng khỏi phép tính dung lượng này.

## Kiến trúc pipeline

```text
EPA AirData → kiểm định ZIP và giải nén → HDFS raw → Pig
                                                     ├→ curated → Hive → Streamlit
                                                     └→ reject
Site/Monitor/Daily AQI → MySQL → Java JDBC → HDFS jdbc → gói JDBC đã xác minh → Docker volume `/air_quality/jdbc/` → Hive 4.0.1
TV3 curated/reject/quality/logs → gói bàn giao đã xác minh → Docker volume `/air_quality/` → Hive → 6 Parquet → TV5
Log từ các job → Flume → HDFS logs
```

| Chặng | Đầu ra dự kiến |
| --- | --- |
| Thu thập và kiểm định | Manifest, từ điển dữ liệu, báo cáo chất lượng đầu vào |
| Lưu trữ | CSV hourly tại `/air_quality/raw/hourly/year=<năm>/parameter_code=<mã>/`. Ba bảng `aqs_sites`, `aqs_monitors`, `daily_aqi_by_county` được xuất từ MySQL vào `/air_quality/jdbc/` bằng Java JDBC; metadata raw ở `/air_quality/metadata/` |
| Thu thập log | Flume chuyển log vận hành đã ghi xong vào `/air_quality/logs/flume/` |
| Làm sạch | Pig ghi bản ghi hợp lệ vào `/air_quality/curated/measurements/` và bản ghi lỗi kèm `reject_reason` vào `/air_quality/reject/hourly/` |
| Phân tích | TV4 chạy Hive 4.0.1 trong Docker Compose; dữ liệu đầu vào được stage vào named volume `/air_quality`, tạo bảng/view và 6 bộ Parquet. Hiện chưa xác nhận Hive đọc trực tiếp HDFS |
| Điều phối | Airflow DAG có 10 task, hiện hỗ trợ sample/sample_pm và kiểm tra preflight; chưa nghiệm thu full end-to-end. Flume agent chạy độc lập |

### Quy ước dữ liệu

- Lưu State Code, County Code, Site Num, Parameter Code và POC dưới dạng chuỗi để giữ số 0 đầu. Khóa Site gồm State Code, County Code và Site Num. Khóa Monitor có thêm Parameter Code và POC.
- Giữ cả ngày giờ địa phương và GMT. Ghi rõ múi giờ, thông số và đơn vị đo khi tổng hợp.
- Giữ `NULL` cho giá trị thiếu và giữ các trường Qualifier và Method (không có Event Type trong 24 cột Hourly). Ghi lại quy tắc và số dòng trước/sau nếu loại bản ghi trùng.
- Dùng AQI do EPA công bố trong Daily Summary khi có. Đối chiếu kết quả với nguồn trước khi đưa lên dashboard.
- Mỗi lần chạy có `run_id` hoặc `batch_id`. Lưu số bản ghi đầu vào, hợp lệ và bị loại, cùng log và đường dẫn đầu ra để kiểm tra lại.

## Dashboard

Dashboard dùng **Streamlit, Plotly và Folium**. Các trang phân tích đọc bảng hoặc tệp tổng hợp xuất từ Hive.

| Trang | Nội dung |
| --- | --- |
| Tổng quan | Số trạm, số bản ghi, khoảng thời gian, tỷ lệ hợp lệ và xu hướng tháng |
| Bản đồ trạm | Vị trí trạm và bộ lọc theo bang, hạt |
| Xu hướng | Biến động theo giờ, ngày, tháng, năm và thống kê min, mean, max, count |
| AQI và sự kiện | Ngày hoặc đợt AQI cần chú ý theo thời gian và khu vực |
| Chất lượng dữ liệu | Giá trị thiếu, qualifier, bản ghi bị loại và bản ghi nghi trùng |
| Trạng thái pipeline | Lần chạy DAG gần nhất, trạng thái task, thời gian và log |

Hai trang **Xu hướng** và **AQI và sự kiện** hỗ trợ tải CSV theo bộ lọc hiện tại.

## Môi trường triển khai

Nhóm dùng **Ubuntu 24.04 LTS/WSL2** cho Hadoop, TV2 và các thành phần chạy Linux native. Riêng TV4 dùng **Docker Desktop + Docker Compose v2** với image Hive 4.0.1; không yêu cầu cài Hive/Tez native trên host. Máy tích hợp/demo cần đủ công cụ thực thi; không phụ thuộc laptop TV2 luôn bật. Lưu ý volume `/air_quality` hiện là filesystem Docker local, không phải HDFS trực tiếp.

| Thành phần | Phiên bản mục tiêu theo tài liệu nhóm |
| --- | --- |
| Java và Hadoop | Java 8 (ưu tiên 8u514), Hadoop 3.3.6 |
| Metadata | MySQL 8.0.46, Java JDBC + Connector/J 8.0.33 |
| Log và ETL | Flume 1.11.0, Pig 0.18.0 |
| Phân tích | Hive 4.0.1 trong Docker image `apache/hive:4.0.1`; Tez runtime bên trong image (cần capture phiên bản container nếu báo cáo yêu cầu) |
| Điều phối và giao diện | Python 3.11, Airflow 3.4.0 theo đề xuất, Streamlit, Plotly, Folium |

Java JDBC đã chạy trên TV2; TV3 kiểm tra Flume HDFS Sink trên môi trường thực tế. Dùng môi trường ảo Python cho Airflow và dashboard, sau đó lưu phiên bản phụ thuộc đã chạy được vào tệp khóa.

## Cấu trúc thư mục

```text
bigdata_N05/
├── 00_Docs/        # Tài liệu và quy chuẩn triển khai
├── 01_Dataset/     # Manifest, từ điển dữ liệu, báo cáo chất lượng
├── 02_Hadoop/      # Cấu hình HDFS và script nạp CSV
├── 03_MySQL/       # Schema và script nạp metadata
├── 04_JDBC/       # Java JDBC, script export và đối chiếu số dòng
├── 05_Flume/      # Cấu hình chuyển log lên HDFS
├── 06_Pig/        # Script kiểm định, làm sạch và thống kê
├── 07_Hive/       # DDL, HiveQL và view tổng hợp
├── 08_Airflow/    # DAG, script tích hợp và phụ thuộc
├── 09_Dashboard/  # Ứng dụng Streamlit và kiểm thử
├── 10_Evidence/   # Log và ảnh minh chứng theo thành viên
├── 11_Results/    # Bảng kết quả và dữ liệu tổng hợp
├── 12_Report/     # Các chương và bản báo cáo tổng hợp
└── README.md
```

## Trình tự chạy thử và nghiệm thu

1. Giải nén một tệp hourly để chạy thử, ví dụ `hourly_88101_2020.zip`. Chuẩn bị thêm dữ liệu mẫu cho Site và Monitor. [Tệp PM2.5 năm 2020 của US EPA](https://aqs.epa.gov/aqsweb/airdata/hourly_88101_2020.zip)
2. Nạp CSV hourly lên HDFS theo mã thông số và năm. Nạp Site/Monitor/Daily AQI lên MySQL, chạy Java JDBC và đối chiếu số dòng với HDFS.
3. Kiểm tra Flume đã chuyển log của lần chạy. Chạy Pig và đối chiếu `input_rows = valid_rows + reject_rows` hoặc giải thích phần chênh lệch do quy tắc lọc.
4. Tạo bảng và phân vùng Hive, kiểm chứng số liệu với mẫu nguồn rồi xuất bảng tổng hợp. Kiểm tra dashboard bằng dữ liệu thật, gồm bộ lọc, bản đồ và tải CSV.
5. Chạy DAG sample/sample_pm trên máy tích hợp, kiểm tra log và thử lại sau một lỗi có kiểm soát. DAG hiện chưa hỗ trợ nghiệm thu full end-to-end. TV4 đã nghiệm thu riêng 18 partition trong 3 năm; không diễn giải kết quả này thành toàn bộ 36 tệp 2020–2025.

## Thành viên và phân công

| Vai trò | Thành viên | Phụ trách | Báo cáo |
| --- | --- | --- | --- |
| TV1 | Vương Đức Hùng | Dữ liệu EPA, manifest, từ điển dữ liệu và kiểm định | Chương 1, 3 |
| TV2 | Trần Thái Dương | HDFS, MySQL, Java JDBC và tổng hợp báo cáo cuối | Chương 2, 4 |
| TV3 | Lê Thị Quỳnh Anh | Flume, log vận hành và làm sạch bằng Pig | Chương 5 |
| TV4 | Đoàn Tiến Đạt | Hive, phân tích, hợp đồng dữ liệu cho dashboard và tổng hợp bảng kiểm thử | Chương 6 |
| TV5 | Nguyễn Duy Biền | Airflow, dashboard và kịch bản demo | Chương 7, 8 |

## Kế hoạch 8 ngày

| Hạn trong tháng 12/2026 | Mốc bàn giao |
| --- | --- |
| 08/12, 20:00 | Thống nhất host, phiên bản, người phụ trách và cách bàn giao. Hỏi giảng viên về Oozie/Airflow |
| 09/12, 20:00 | Hoàn tất tải dữ liệu, lập manifest có SHA-256, chốt schema và chạy thử từng thành phần |
| 10/12, 20:00 | Nạp raw và metadata, kiểm tra tích hợp HDFS → Pig → Hive trên tập đại diện |
| 11/12, 20:00 | Hoàn thiện các truy vấn và dashboard cơ bản, gửi bản nháp báo cáo cùng minh chứng |
| 12/12, 20:00 | Chạy thử toàn tuyến lần 1, dashboard đọc dữ liệu Hive thật |
| 13/12, 20:00 | Chạy thử toàn tuyến lần 2, đóng băng tính năng và gửi các chương cho TV2 |
| 14/12, 18:00 và 22:00 | TV2 phát hành báo cáo v1 lúc 18:00. Cả nhóm đọc chéo và duyệt DOCX/PDF lúc 22:00 |
| 15/12, trước giờ nộp | Kiểm tra báo cáo, mã nguồn, cấu hình, minh chứng và demo. Lưu xác nhận nộp bài |

## Làm việc trên Git

- `main` là nhánh tích hợp chính thức của nhóm. Các nhánh feature cũ được giữ làm lịch sử; mọi thay đổi mới phải tạo nhánh từ `main`, kiểm tra và mở Pull Request vào `main`. Không phát triển tiếp trên các nhánh cũ đã hợp nhất.
- Lưu ZIP và CSV nguồn ngoài repo, trên ổ local đủ dung lượng hoặc ổ dùng chung nếu có. Đưa mã nguồn, manifest, schema, cấu hình mẫu và hướng dẫn lên Git. Quản lý mật khẩu và token qua biến môi trường hoặc cơ chế quản lý bí mật của công cụ.
- Khi bàn giao, gửi lệnh đã chạy, schema, đường dẫn đầu ra và log hoặc ảnh minh chứng. Cập nhật tiến độ và vướng mắc trước 20:00 hằng ngày.

## Tài liệu nội bộ

- [Hướng dẫn dữ liệu và manifest của TV1](README_dataset.md).

- [Hướng dẫn chung cập nhật](00_Docs/01_HUONG_DAN_CHUNG_VA_PHAN_CONG_5_THANH_VIEN_CAP_NHAT.docx) — phạm vi, quy chuẩn, môi trường và phân công.
- [Kế hoạch 8 ngày cập nhật](00_Docs/02_KE_HOACH_TRIEN_KHAI_8_NGAY_CAP_NHAT.xlsx) — thời hạn, mốc tích hợp và điều kiện bàn giao.
- [Quy trình báo cáo cập nhật](00_Docs/03_QUY_TRINH_VIET_VA_TONG_HOP_BAO_CAO_CAP_NHAT.docx).
