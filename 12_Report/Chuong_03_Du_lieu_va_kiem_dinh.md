# Chương 3 Thu thập và kiểm định dữ liệu

## 3.1 Thu thập và lưu trữ

Bộ dữ liệu hourly gồm một ZIP cho mỗi cặp mã và năm, theo mẫu `hourly_<mã>_<năm>.zip`. Mỗi ZIP chứa CSV nguồn. Các mã được dùng gồm ozone (`44201`), sulfur dioxide (`42401`), carbon monoxide (`42101`), nitrogen dioxide (`42602`), PM2.5 (`88101`) và PM10 (`81102`). Nhóm lưu ZIP ở thư mục dữ liệu và ghi nguồn, dung lượng thực tế, SHA-256, ngày tải và trạng thái xác minh trong manifest. Cả 36 ZIP giai đoạn 2020–2025 đã qua kiểm tra CRC và header CSV. [Danh mục EPA AirData](https://aqs.epa.gov/aqsweb/airdata/download_files.html#hourly) · [Manifest hourly](../01_Dataset/manifest/manifest_hourly.csv)

Site Listing có 20.994 bản ghi và Monitor Listing có 370.090 bản ghi. Khóa trạm trong hai tệp gồm mã bang, hạt và trạm. Sáu CSV AQI theo ngày theo hạt có tổng cộng 1.955.380 bản ghi. AQI lấy trực tiếp từ trường `AQI` do EPA công bố. Dung lượng các tệp bổ trợ được ghi trong manifest riêng. [Manifest dữ liệu bổ trợ](../01_Dataset/manifest/manifest_supplementary.csv)

## 3.2 Từ điển dữ liệu và khóa

CSV hourly có 24 trường gồm mã định danh, vị trí, thông số, thời gian địa phương và GMT, giá trị đo, đơn vị, giới hạn phát hiện, độ không đảm bảo, qualifier và thông tin phương pháp. Các mã cần giữ số 0 đầu được đọc dưới dạng chuỗi. Trong dữ liệu bổ trợ, `Site Number` được ánh xạ về cùng tên chuẩn `site_num` như trường `Site Num` của hourly. [Từ điển dữ liệu hourly](../01_Dataset/data_dictionary/data_dictionary.xlsx) · [Mô tả trường EPA](https://aqs.epa.gov/aqsweb/airdata/FileFormats.html)

| Mục đích | Trường khóa theo tên chuẩn đề xuất |
| --- | --- |
| Nhận diện trạm | `state_code + county_code + site_num` |
| Nhận diện monitor | Khóa trạm + `parameter_code + poc` |
| Tìm bản ghi hourly nghi trùng | Khóa monitor + `date_local + time_local + method_code` |
| Nhận diện bản ghi AQI theo hạt và ngày | `state_code + county_code + date` |

Trong hai danh mục tải về, mỗi khóa Site và Monitor xuất hiện một lần và toàn bộ Monitor có khóa Site tương ứng. Cả 982 khóa monitor phân biệt trong mẫu PM2.5 năm 2020 đều khớp Monitor Listing. Sau khi nhập MySQL, nhóm đối chiếu lại số dòng và khóa với tệp nguồn. [Hướng dẫn đầu vào và ánh xạ](../README_dataset.md#trường-dùng-khi-nạp-dữ-liệu-bổ-trợ)

## 3.3 Phương pháp kiểm định

Ở cấp tệp, nhóm đối chiếu danh sách 36 cặp mã và năm, xác minh CRC của dữ liệu nén, kiểm tra header và tính SHA-256. Chế độ kiểm định từng dòng kiểm tra độ rộng dòng, giá trị thiếu, kiểu số và ngày giờ, miền tọa độ, mã thông số và năm địa phương. Khóa nghi trùng được đếm trong cơ sở dữ liệu SQLite tạm. Script giữ nguyên các bản ghi gốc và thống kê theo từng nhóm khóa. [Script kiểm định](../src/process_data.py)

## 3.4 Kết quả mẫu PM2.5 năm 2020

| Chỉ số | Kết quả |
| --- | ---: |
| Bản ghi quan sát | 7.528.605 |
| Chênh lệch so với số bản ghi EPA công bố | 0 |
| Bản ghi sai số cột, sai mã, lệch năm hoặc ngoài miền tọa độ | 0 |
| Bản ghi thiếu thành phần khóa nghi trùng | 0 |
| Nhóm nghi trùng theo khóa kiểm định | 0 |
| Bản ghi thiếu `Uncertainty` | 7.528.605 |
| Bản ghi thiếu `Qualifier` | 7.180.058 |
| Bản ghi có `Qualifier` | 348.547 |

Toàn bộ bản ghi mẫu sử dụng đơn vị `Micrograms/cubic meter (LC)`. Giữ giá trị thiếu dưới dạng `NULL` trong bảng phân tích và giữ nguyên mã qualifier có mặt để hỗ trợ truy vết chất lượng. Kết quả trên mô tả toàn bộ CSV mẫu PM2.5 năm 2020. [Báo cáo chi tiết](../01_Dataset/quality_report/data_quality_initial.xlsx) · [Log chạy mẫu](../10_Evidence/TV1/sample_88101_2020.log) · [Số dòng công bố của EPA](https://aqs.epa.gov/aqsweb/airdata/download_files.html#hourly)


## 3.5. Phân biệt phạm vi dữ liệu nguồn và phạm vi nghiệm thu

Bộ nguồn gồm 36 ZIP hourly tương ứng sáu năm 2020–2025 và sáu thông số. Kết quả kiểm định mẫu tại mục 3.4 là minh chứng lịch sử, không phải số liệu tổng hợp cho toàn bộ nguồn. Phạm vi xử lý Curated/Hive đã được tích hợp trên SUN gồm 18 tổ hợp năm–thông số trong 2023–2025. Bảng quality summary của lần bàn giao ghi nhận 89.363.969 input/valid, 0 reject và 0 duplicate candidates; các số này thuộc phạm vi 18 partition và được trình bày chi tiết tại Chương 5, 6 và 9. Không dùng chúng thay cho kiểm định độc lập từng ZIP nguồn.
