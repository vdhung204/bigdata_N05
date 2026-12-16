# Chương 4 Lưu trữ dữ liệu trên HDFS, MySQL và Java JDBC

## 4.1. Phạm vi thực hiện

TV2 phụ trách lưu trữ dữ liệu nguồn trên HDFS, nạp dữ liệu danh mục và Daily AQI vào MySQL, sau đó sử dụng Java JDBC để xuất ba bảng sang HDFS. Công đoạn này tạo đầu vào thống nhất cho TV3, TV4 và TV5. TV2 không thực hiện làm sạch dữ liệu Hourly; dữ liệu raw được giữ nguyên để TV3 kiểm định và xử lý ở bước tiếp theo.

Đầu vào gồm:

- 36 tệp ZIP Hourly, tương ứng sáu mã thông số trong sáu năm 2020–2025.
- Hai tệp bổ trợ Site Listing và Monitor Listing.
- Sáu tệp Daily AQI theo năm.
- Manifest và từ điển dữ liệu do TV1 quản lý.

Tổng dung lượng nén của 36 ZIP Hourly theo manifest là 1.397.053.515 byte. Sau khi giải nén và lưu trên HDFS, dữ liệu Hourly chiếm 45.905.751.710 byte. Việc phân biệt dung lượng ZIP và dung lượng CSV sau giải nén là cần thiết khi tính toán dung lượng đĩa.

## 4.2. Môi trường triển khai

Môi trường TV2 được kiểm chứng trong Ubuntu 24.04 LTS chạy trên WSL2. Các phiên bản chính:

| Thành phần | Phiên bản ghi nhận |
|---|---|
| Hệ điều hành | Ubuntu 24.04 LTS |
| Java | Eclipse Temurin 8u514 |
| Hadoop | 3.3.6 |
| MySQL | 8.0.46 |
| MySQL Connector/J | 8.0.33 |
| Python | Python 3.12 hệ thống Ubuntu (theo README_storage.md) |

HDFS sử dụng NameNode tại hdfs://localhost:9000. Cấu hình HDFS đặt hệ số replication bằng 1 và thư mục dữ liệu NameNode/DataNode dưới thư mục Hadoop của người dùng. Đây là môi trường một DataNode phục vụ kiểm thử và triển khai cục bộ, không phải cụm nhiều máy có dự phòng dữ liệu.

## 4.3. Tổ chức dữ liệu trên HDFS

### 4.3.1. Cấu trúc thư mục

TV2 tổ chức dữ liệu theo loại và phạm vi thời gian:

| Nhóm dữ liệu | Đường dẫn HDFS | Số tệp |
|---|---|---:|
| Hourly raw | /air_quality/raw/hourly/year=YYYY/parameter_code=XXXXX/ | 36 |
| Site và Monitor raw | /air_quality/metadata/ | 2 |
| Daily AQI raw | /air_quality/raw/daily_aqi/year=YYYY/ | 6 |
| Dữ liệu xuất JDBC | /air_quality/jdbc/ | 3 |

Tên tệp Hourly theo mẫu hourly_<parameter_code>_<year>.csv. Việc đặt năm và mã thông số thành các cấp thư mục giúp xác định dữ liệu cần dùng bằng đường dẫn, đồng thời tương thích với cách tổ chức phân vùng của tầng phân tích.

Các tệp metadata được giữ riêng trong thư mục metadata. Daily AQI được phân chia theo năm vì dữ liệu có một tệp cho mỗi năm. Ba tệp JDBC được đặt trong thư mục riêng, không ghi đè hoặc trộn với các tệp raw tương ứng.

### 4.3.2. Quy mô dữ liệu đã lưu

Kết quả kiểm tra HDFS của TV2 ghi nhận:

| Nhóm dữ liệu | Số tệp CSV | Dung lượng |
|---|---:|---:|
| Hourly raw | 36 | 45.905.751.710 byte |
| Site và Monitor raw | 2 | 166.715.936 byte |
| Daily AQI raw | 6 | 158.120.402 byte |
| JDBC export | 3 | 330.044.539 byte |
| **Tổng CSV** | **47** | **46.560.632.587 byte** |

Báo cáo fsck tổng hợp dưới /air_quality ghi nhận 48 tệp, 374 block và tổng 46.560.634.196 byte. Chênh lệch 1.609 byte so với tổng bốn nhóm CSV là một tệp báo cáo bổ sung được lưu trong vùng dữ liệu. Kết quả fsck ghi trạng thái HEALTHY, một DataNode, một rack, không có missing block hoặc corrupt block.

Trạng thái HEALTHY xác nhận HDFS đọc được các block và không phát hiện block thiếu/hỏng tại thời điểm kiểm tra. Do cấu hình replication bằng 1 và chỉ có một DataNode, kết quả này không chứng minh dữ liệu có bản sao dự phòng khi ổ đĩa hoặc máy chủ gặp sự cố.

## 4.4. Nạp dữ liệu Hourly và dữ liệu bổ trợ lên HDFS

### 4.4.1. Kiểm tra manifest và tệp nguồn

Quy trình nạp dữ liệu được triển khai trong bootstrap_data.py và được gọi qua run_ingestion.sh. Script đọc hai manifest do TV1 quản lý, kiểm tra phạm vi dữ liệu và đối chiếu danh sách tệp mong đợi:

- 36 tệp Hourly, gồm sáu mã 42101, 42401, 42602, 44201, 81102 và 88101 trong sáu năm 2020–2025.
- Tám tệp bổ trợ, gồm Site Listing, Monitor Listing và sáu tệp Daily AQI.

Với mỗi tệp, chương trình kiểm tra URL phải sử dụng HTTPS và đúng máy chủ/đường dẫn EPA, kiểm tra kích thước khai báo và SHA-256 trong manifest. Tệp ZIP phải có đúng một thành phần CSV với tên khớp quy ước. Nếu ZIP không hợp lệ, chương trình dừng thay vì đưa dữ liệu không xác định lên HDFS.

### 4.4.2. Nạp Hourly

Đối với Hourly, chương trình đọc trực tiếp thành phần CSV bên trong ZIP theo từng khối 8 MiB và truyền luồng dữ liệu vào HDFS. Cách này hạn chế tạo thêm một bản CSV đầy đủ trên ổ đĩa cục bộ.

Quy trình ghi gồm các bước:

1. Xác minh ZIP cục bộ với kích thước và SHA-256 theo manifest.
2. Kiểm tra cấu trúc ZIP và tên CSV bên trong.
3. Tạo thư mục phân vùng đích nếu chưa tồn tại.
4. Ghi dữ liệu vào một đường dẫn tạm có gắn mã lượt chạy.
5. Tính SHA-256 của luồng CSV đọc từ ZIP và đối chiếu với nội dung đọc lại từ HDFS.
6. Kiểm tra kích thước tệp trên HDFS.
7. Chỉ khi các kiểm tra đạt, đổi tên tệp tạm sang đường dẫn chính thức.

Nếu đường dẫn Hourly đã tồn tại, script hiện tại kiểm tra kích thước và ghi nhận bỏ qua; nhánh này không tính lại SHA-256 toàn bộ tệp HDFS. Vì vậy, kết quả bỏ qua do kích thước khớp không được diễn giải thành một lần kiểm định nội dung đầy đủ.

### 4.4.3. Nạp Site, Monitor và Daily AQI

Đối với các ZIP bổ trợ, chương trình tải và xác minh ZIP, giải nén CSV vào thư mục cục bộ, kiểm tra kích thước và đối chiếu nội dung trước khi nạp lên HDFS. Nếu tệp đích đã tồn tại, chương trình so sánh checksum thay vì ghi đè. Các tệp được đặt theo nhóm dữ liệu:

- Site Listing và Monitor Listing tại /air_quality/metadata/.
- Daily AQI theo năm tại /air_quality/raw/daily_aqi/year=YYYY/.

### 4.4.4. Chế độ chạy

Script hỗ trợ hai chế độ:

- **sample:** nạp Hourly PM2.5 năm 2020 và tám tệp bổ trợ. Đây là tập đại diện dùng để kiểm tra các bước tiếp theo.
- **full:** nạp đủ 36 tệp Hourly và tám tệp bổ trợ.

Sau khi nạp, run_ingestion.sh gọi verify_outputs.sh. Chế độ full kiểm tra số lượng 36 tệp Hourly, tổng dung lượng Hourly theo cấu hình, sáu tệp Daily AQI, hai tệp metadata và trạng thái fsck. Chế độ sample kiểm tra tệp PM2.5 năm 2020 cùng các tệp bổ trợ.

## 4.5. Nạp dữ liệu quan hệ vào MySQL

### 4.5.1. Tạo bảng và kiểm tra đầu vào

Dữ liệu Site, Monitor và Daily AQI được nạp vào cơ sở dữ liệu air_quality. Script import_mysql.py kiểm tra header, số cột, các trường khóa và số dòng nguồn trước khi import.

Các số liệu đầu vào được cố định trong cấu hình kiểm tra:

| Bảng | Số cột | Số dòng kỳ vọng | Khóa chính |
|---|---:|---:|---|
| aqs_sites | 28 | 20.994 | state_code, county_code, site_number |
| aqs_monitors | 32 | 370.090 | state_code, county_code, site_number, parameter_code, poc |
| daily_aqi_by_county | 10 | 1.955.380 | state_code, county_code, aqi_date |

Header được chuẩn hóa về snake_case. Trường Date của Daily AQI được ánh xạ thành aqi_date. Script kiểm tra chính xác header Daily AQI, độ rộng từng dòng và giá trị rỗng ở các trường khóa. Dữ liệu được đọc bằng CSV parser để xử lý dấu phẩy và dấu ngoặc kép trong trường văn bản; không tách dòng bằng thao tác split dấu phẩy.

### 4.5.2. Cơ chế import an toàn

Script sử dụng thư mục secure_file_priv do MySQL cấu hình. Dữ liệu CSV được chuyển thành tệp TSV tạm, trong đó ký tự đặc biệt như tab, xuống dòng, dấu gạch chéo ngược và NULL được escape theo quy tắc import.

Quá trình nạp được thực hiện theo các bước:

1. Kiểm tra tổng số dòng của các CSV nguồn có khớp số lượng kỳ vọng.
2. Tạo bảng staging với khóa chính tương ứng.
3. Đưa tệp TSV vào thư mục MySQL được phép đọc.
4. Thực hiện LOAD DATA INFILE với bộ ký tự utf8mb4 và chế độ SQL nghiêm ngặt.
5. Kiểm tra số warning và số dòng trong bảng staging.
6. Nếu không có warning và số dòng khớp, đổi tên bảng staging thành bảng chính thức.
7. Xóa tệp TSV tạm; nếu có lỗi, xóa bảng staging để không công bố bảng chưa hoàn chỉnh.

Cách nạp qua staging giúp giữ bảng chính thức không ở trạng thái nạp dở. Script không tự ghi đè bảng đã tồn tại. Nếu bảng đã tồn tại và số dòng bằng số kỳ vọng, script bỏ qua theo kiểm tra số dòng; trường hợp này không phải đối chiếu từng giá trị của toàn bộ bảng.

### 4.5.3. Kết quả import MySQL

Log import ghi nhận:

| Bảng | Số dòng CSV | Số dòng MySQL |
|---|---:|---:|
| aqs_sites | 20.994 | 20.994 |
| aqs_monitors | 370.090 | 370.090 |
| daily_aqi_by_county | 1.955.380 | 1.955.380 |
| **Tổng** | **2.346.464** | **2.346.464** |

Tổng số dòng của ba bảng là 2.346.464. Log ghi MYSQL IMPORT COMPLETED. Các khóa được khai báo làm khóa chính ở bảng staging, nhờ đó các bản ghi trùng khóa không được công bố thành bảng chính thức.

## 4.6. Xuất MySQL sang HDFS bằng Java JDBC

### 4.6.1. Tài khoản và kết nối

TV2 tạo tài khoản tv2_jdbc_reader chỉ có quyền SELECT trên cơ sở dữ liệu air_quality và giới hạn kết nối ở địa chỉ 127.0.0.1. Mật khẩu được sinh ngẫu nhiên, lưu tại thư mục cấu hình riêng của người dùng với quyền truy cập hạn chế; không lưu mật khẩu trong repository.

Chương trình Java sử dụng MySQL Connector/J 8.0.33. Kết nối được thiết lập tới MySQL tại 127.0.0.1:3306, cơ sở dữ liệu air_quality. URL kết nối bật useCursorFetch, đặt serverTimezone=UTC, đồng thời dùng sslMode=DISABLED và allowPublicKeyRetrieval=true cho môi trường MySQL cục bộ. Cấu hình này không nên được tái sử dụng nguyên trạng cho kết nối MySQL từ xa. Mật khẩu được truyền qua biến môi trường AQ_JDBC_PASSWORD. Tùy chọn useCursorFetch và fetch size được sử dụng để đọc kết quả theo luồng, thay vì tải toàn bộ bảng vào bộ nhớ.

### 4.6.2. Cơ chế xuất dữ liệu

Chương trình JdbcToHdfs.java lần lượt xuất ba bảng aqs_sites, aqs_monitors và daily_aqi_by_county. Mỗi truy vấn sắp xếp theo khóa tương ứng để kết quả có thứ tự ổn định.

Dữ liệu được ghi thành CSV UTF-8. Chương trình đặt giá trị trong dấu ngoặc kép và nhân đôi dấu ngoặc kép xuất hiện trong nội dung trường. Giá trị NULL được ghi thành trường rỗng. Chương trình truyền dữ liệu qua luồng vào lệnh HDFS thay vì tạo tệp CSV trung gian đầy đủ trên máy.

Tệp được ghi trước vào đường dẫn tạm trong /air_quality/jdbc/. Sau khi truy vấn kết thúc, chương trình so sánh số dòng xuất với COUNT(*) của bảng MySQL. Nếu số dòng khớp và lệnh HDFS thành công, tệp tạm được đổi tên thành:

- /air_quality/jdbc/aqs_sites.csv
- /air_quality/jdbc/aqs_monitors.csv
- /air_quality/jdbc/daily_aqi_by_county.csv

Nếu tệp đích đã tồn tại, chương trình bỏ qua và ghi rõ rằng tệp hiện có chưa được xác minh lại ở bước export. Do đó, cần sử dụng bước verify_jdbc.py và lưu ý giới hạn kiểm tra của script.

### 4.6.3. Kiểm tra kết quả JDBC

Script run_jdbc_logged.sh gọi chương trình Java, sau đó chạy verify_jdbc.py. Script kiểm tra header, số cột, các cột khóa, độ rộng của từng dòng CSV và tổng số dòng đọc được từ HDFS. Log JDBC ghi nhận kết nối MySQL thành công và ba bảng được xuất đủ số dòng.

| Tệp HDFS | Số dòng dữ liệu | Số cột |
|---|---:|---:|
| aqs_sites.csv | 20.994 | 28 |
| aqs_monitors.csv | 370.090 | 32 |
| daily_aqi_by_county.csv | 1.955.380 | 10 |
| **Tổng** | **2.346.464** | |

Dung lượng ba tệp JDBC trên HDFS được ghi nhận là 330.044.539 byte. Việc kiểm chứng hiện tại xác nhận cấu trúc và số dòng; log dự án cũng ghi nhận đối chiếu nội dung mẫu. Không diễn giải kết quả này thành phép so sánh toàn bộ từng giá trị giữa mọi dòng MySQL và CSV.

## 4.7. Kiểm tra tính toàn vẹn và trạng thái HDFS

TV2 thực hiện nhiều cấp kiểm tra:

- **Cấp ZIP:** đối chiếu tên tệp, số lượng thành phần CSV, CRC và kích thước giải nén; báo cáo ZIP ghi nhận 36/36 tệp Hourly đạt.
- **Cấp header:** kiểm tra 36 tệp Hourly đều có 24 cột theo cùng một thứ tự; báo cáo không ghi nhận lỗi ZIP/CSV hoặc lỗi mẫu hàng.
- **Cấp nội dung mẫu:** tệp audit ghi rõ phạm vi 10 tệp Hourly đầu tiên trong manifest, tổng 47.862.645 dòng; các tệp đã hoàn tất trong phạm vi audit có SHA-256 khớp và không có dòng sai cấu trúc. Không suy rộng kết quả audit sâu này thành kiểm tra từng dòng của cả 36 tệp.
- **Cấp HDFS:** kiểm tra số tệp, dung lượng, trạng thái fsck, số block, missing block và corrupt block.
- **Cấp MySQL/JDBC:** đối chiếu số dòng nguồn, bảng MySQL và CSV JDBC; kiểm tra header, khóa và cấu trúc CSV.

Kết quả fsck cuối cùng ghi:

| Chỉ số | Kết quả |
|---|---:|
| Trạng thái HDFS | HEALTHY |
| DataNode | 1 |
| Rack | 1 |
| Số tệp theo fsck | 48 |
| Số block đã kiểm tra | 374 |
| Missing blocks | 0 |
| Corrupt blocks | 0 |
| Replication factor mặc định | 1 |

Các bằng chứng được lưu tại thư mục 10_Evidence/TV2, gồm báo cáo nạp Hourly, báo cáo kiểm tra ZIP, kết quả audit header, log MySQL import, log JDBC import và tệp tv2_final_validation.txt.

## 4.8. Quy trình chạy lại và lưu ý vận hành

Các lệnh dưới đây mô tả thứ tự triển khai trên môi trường mới. Trước khi chạy cần kiểm tra dung lượng đĩa thực, đường dẫn AQ_DATA_ROOT và trạng thái HDFS. Không format NameNode của cụm đã có dữ liệu.

~~~bash
# Nạp dữ liệu raw theo phạm vi đã chọn
bash 02_Hadoop/scripts/run_ingestion.sh sample

# Hoặc nạp toàn bộ nếu môi trường đã đủ dung lượng và chưa có dữ liệu đích
bash 02_Hadoop/scripts/run_ingestion.sh full

# Khởi động MySQL và tạo database nếu chưa có
sudo service mysql start
sudo mysql -e "CREATE DATABASE IF NOT EXISTS air_quality CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"

# Nạp ba bảng quan hệ
python3 -u 03_MySQL/import_mysql.py

# Tạo tài khoản chỉ đọc và xuất dữ liệu JDBC lên HDFS
bash 04_JDBC/setup_reader.sh
bash 04_JDBC/run_jdbc_logged.sh
~~~

Trong quá trình vận hành cần lưu ý:

- Chế độ full chứa khoảng 45,91 GB dữ liệu Hourly sau giải nén; README_storage yêu cầu tối thiểu khoảng 60 GiB trống trước khi tải/nạp, chưa tính các phần mềm và dữ liệu trung gian khác.
- Không chạy đồng thời nhiều job ghi vào cùng đường dẫn HDFS.
- Không xóa hoặc ghi đè dữ liệu đã nghiệm thu chỉ để chạy lại cho có log mới.
- Không đưa mật khẩu JDBC, khóa riêng, database dump hoặc dữ liệu nguồn dung lượng lớn vào Git.
- Trong DAG xử lý mẫu trước đây, MySQL và tài khoản JDBC cần được chuẩn bị trước; task JDBC chỉ thực hiện bước xuất. DAG nghiệm thu hiện hành ngày 16/12/2026 không gọi lại JDBC hoặc import_mysql.py, mà kiểm tra các đầu ra đã có.

## 4.9. Đánh giá và giới hạn

Kết quả TV2 xác nhận dữ liệu Hourly và dữ liệu bổ trợ đã được lưu trên HDFS; ba bảng MySQL đã được nạp đủ số dòng; Java JDBC đã xuất ba bảng sang HDFS. Các bước kiểm tra cấu trúc, dung lượng và trạng thái HDFS tạo cơ sở bàn giao cho TV3 và TV4.

Tuy nhiên, cần nêu rõ các giới hạn để tránh kết luận vượt quá bằng chứng:

1. HDFS chỉ có một DataNode và replication bằng 1, vì vậy chưa có dự phòng khi DataNode hoặc ổ đĩa hỏng.
2. Báo cáo audit nội dung sâu của TV2 giới hạn ở 10 tệp Hourly đầu tiên; báo cáo header và ZIP bao phủ 36 tệp nhưng không thay thế việc audit toàn bộ từng dòng.
3. Khi tệp Hourly đã tồn tại, bootstrap_data.py chỉ kiểm tra kích thước HDFS trước khi bỏ qua, không tính lại SHA-256 ở nhánh này.
4. Khi bảng MySQL đã tồn tại và có đúng số dòng, import_mysql.py bỏ qua theo số dòng, không so sánh toàn bộ nội dung.
5. Khi tệp JDBC đã tồn tại, JdbcToHdfs.java bỏ qua tệp đó; verify_jdbc.py kiểm tra header, khóa, độ rộng và số dòng, không chứng minh mọi giá trị đều trùng nguồn.
6. Việc thay Sqoop bằng Java JDBC cần được giảng viên chấp thuận nếu đề bài yêu cầu bắt buộc công cụ Sqoop.

Các giới hạn trên được giữ lại trong báo cáo để phân biệt giữa kết quả đã chạy, phạm vi đã kiểm tra và phần cần kiểm thử bổ sung.

**Tài liệu và minh chứng:** [README lưu trữ TV2](../README_storage.md), [Data Contract](../00_Docs/DATA_CONTRACT.md), [bằng chứng TV2](../10_Evidence/TV2/README.md), [báo cáo kiểm định HDFS](../10_Evidence/TV2/tv2_final_validation.txt), [log MySQL](../10_Evidence/TV2/mysql_import.log), [log JDBC](../10_Evidence/TV2/jdbc_import.log).


### Liên hệ với nghiệm thu tích hợp

Lượt Airflow cuối ngày 16/12/2026 kiểm định chỉ đọc HDFS trong phạm vi 18 partition Curated của 2023–2025. Kết quả thành công không đồng nghĩa đã nạp lại 36 tệp raw hoặc chạy lại Java JDBC. Các bước nạp và xuất dữ liệu của TV2 được đánh giá bằng minh chứng riêng trong chương này; kết quả nghiệm thu chung trình bày tại Chương 9.
