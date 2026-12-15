> **Cập nhật phạm vi downstream 16/12/2026:** TV1 vẫn bàn giao 36 ZIP Hourly nguồn giai đoạn 2020–2025. Phạm vi Curated/Hive đã nghiệm thu hiện tại chỉ là 18 partition (2023–2025 × sáu mã EPA). Không hiểu 18 partition là số ZIP nguồn còn lại; cũng không ghi TV3/TV4 đã xử lý Curated đủ 36 partition. Manifest và checksum nguồn không thay đổi.
>
# Dataset EPA AQS — TV1

Phạm vi đồ án gồm sáu mã thông số (`44201`, `42401`, `42101`, `42602`, `88101`, `81102`) trong giai đoạn 2020–2025. Mỗi cặp mã và năm có một tệp `hourly_<mã>_<năm>.zip`. Điều kiện nghiệm thu dữ liệu chính là đủ 36 ZIP và tổng dung lượng thực tế trên 1.000.000.000 byte. [Danh mục dữ liệu US EPA AirData](https://aqs.epa.gov/aqsweb/airdata/download_files.html)

## Kiểm định dữ liệu

Khóa kiểm định bản ghi nghi trùng gồm `State Code + County Code + Site Num + Parameter Code + POC + Date Local + Time Local + Method Code`. Giá trị thiếu là trường rỗng hoặc chỉ có khoảng trắng. Script giữ nguyên các giá trị nguồn. Các tên và kiểu trường trong từ điển là đề xuất để TV2, TV3 và TV4 cùng chốt. [Mô tả trường hourly của EPA](https://aqs.epa.gov/aqsweb/airdata/FileFormats.html)

## Cách chạy lại

Từ thư mục gốc của repo, chạy bằng Python 3.11 trở lên.

```powershell
python src/process_data.py --zip-only
```

Lệnh này kiểm tra tính toàn vẹn của ZIP, header CSV và tính SHA-256. Để thống kê chất lượng theo từng dòng, chạy kiểm định đầy đủ.

```powershell
python src/process_data.py
```

Để chạy lại kiểm định dùng cho báo cáo mẫu PM2.5 năm 2020, dùng lệnh dưới đây. Báo cáo mẫu được ghi vào `data/EPA_AQS/validation/sample_88101_2020/`.

```powershell
python src/process_data.py --sample 88101 2020
```

Script đọc CSV trực tiếp từ ZIP và giữ các mã có số 0 đầu ở dạng chuỗi. Chế độ kiểm định từng dòng ghi manifest, danh sách tệp thiếu, số liệu tổng quan, chất lượng theo cột và phân bố qualifier, đơn vị. Nếu đặt dữ liệu ở ổ dùng chung, chỉ tới thư mục chứa `downloads/` bằng `--data-root`.

```powershell
python src/process_data.py --data-root 'D:\EPA_AQS'
```

## Bàn giao

- [Manifest hourly](01_Dataset/manifest/manifest_hourly.csv) ghi nhận 36 ZIP, tổng 1.397.053.515 byte. [Danh sách ZIP còn thiếu](01_Dataset/manifest/missing_hourly.csv) chỉ có header.
- [Từ điển 24 trường hourly](01_Dataset/data_dictionary/data_dictionary.xlsx) dùng mẫu 2020 và ghi các kiểu đề xuất để TV2–TV4 duyệt.
- [Báo cáo chất lượng mẫu PM2.5 năm 2020](01_Dataset/quality_report/data_quality_initial.xlsx) và [log kiểm định](10_Evidence/TV1/sample_88101_2020.log). Mẫu có 7.528.605 bản ghi, khớp số bản ghi EPA công bố. [Danh mục EPA](https://aqs.epa.gov/aqsweb/airdata/download_files.html#hourly)
- [Manifest dữ liệu bổ trợ](01_Dataset/manifest/manifest_supplementary.csv) ghi nhận Site Listing, Monitor Listing và sáu ZIP AQI theo ngày theo hạt.
- [Chương 1](12_Report/Chuong_01_Tong_quan.md) và [Chương 3](12_Report/Chuong_03_Du_lieu_va_kiem_dinh.md) là bản nháp để TV2 tổng hợp.

### Đầu vào chạy thử

Các đường dẫn dưới đây tính từ thư mục chứa dữ liệu `EPA_AQS/`. Khi bàn giao qua ổ dùng chung, giữ cấu trúc thư mục để dùng lại lệnh kiểm định.

| Đầu vào | Đường dẫn | Phạm vi |
| --- | --- | --- |
| ZIP hourly | `downloads/hourly_<mã>_<năm>.zip` | 36 ZIP cho 2020–2025 |
| CSV hourly mẫu | `extracted/parameter=88101/year=2020/hourly_88101_2020.csv` | 7.528.605 bản ghi, ~2,08 GB |
| Site Listing | `supplementary/extracted/aqs_sites.csv` | 20.994 bản ghi |
| Monitor Listing | `supplementary/extracted/aqs_monitors.csv` | 370.090 bản ghi |
| AQI theo ngày theo hạt | `supplementary/extracted/daily_aqi_by_county_<năm>.csv` | 1.955.380 bản ghi cho 2020–2025 |

### Trường dùng khi nạp dữ liệu bổ trợ

| Nguồn | Khóa đề xuất | Trường dùng trong pipeline |
| --- | --- | --- |
| Site Listing | `State Code + County Code + Site Number` | `Latitude`, `Longitude`, `Datum` cho bản đồ. `State Name`, `County Name`, `Local Site Name` cho bộ lọc và hiển thị. |
| Monitor Listing | Khóa Site + `Parameter Code + POC` | `Parameter Name`, `Monitor Type`, `First Year of Data`, `Last Sample Date`, `Last Method Code` và `Last Method` để mô tả monitor. |
| AQI theo hạt | `State Code + County Code + Date` | `AQI`, `Category`, `Defining Parameter`, `Defining Site` và `Number of Sites Reporting` cho phân tích AQI công bố. |

Ánh xạ `Site Number` trong metadata và `Site Num` trong hourly về `site_num`. Giữ mã bang, mã hạt, mã trạm, mã thông số, POC và `Defining Site` ở dạng chuỗi. Đọc tên cột AQI theo header nguồn, trong đó cột tên hạt ghi là `county Name`. Các file Site và Monitor là ảnh chụp danh mục tại thời điểm EPA trích xuất. Dùng `Method Code` của dòng hourly khi cần phương pháp đo tại thời điểm lấy mẫu. [Mô tả trường và định danh của EPA](https://aqs.epa.gov/aqsweb/airdata/FileFormats.html)
