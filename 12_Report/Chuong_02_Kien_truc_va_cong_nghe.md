# Chương 2 Cơ sở công nghệ và kiến trúc hệ thống

## 2.1. Mục tiêu của kiến trúc

Đồ án xử lý dữ liệu quan trắc chất lượng không khí theo giờ của US EPA trong giai đoạn 2020–2025. Dữ liệu gồm nhiều tệp CSV có dung lượng lớn, đi kèm thông tin danh mục trạm, thiết bị quan trắc và chỉ số AQI theo ngày. Vì vậy, hệ thống cần đáp ứng đồng thời các yêu cầu: lưu trữ dữ liệu thô có tổ chức; giữ nguyên khả năng truy vết về tệp nguồn; quản lý dữ liệu danh mục có cấu trúc; chuyển dữ liệu sang các tầng xử lý và phân tích; đồng thời ghi nhận trạng thái thực thi để phục vụ kiểm tra.

Kiến trúc được chia thành các tầng theo trách nhiệm. HDFS lưu dữ liệu thô và các tệp bàn giao giữa thành phần. MySQL quản lý dữ liệu danh mục và Daily AQI ở dạng quan hệ. Chương trình Java sử dụng JDBC để xuất các bảng MySQL sang HDFS. Flume thu thập log vận hành, Pig làm sạch dữ liệu Hourly, Hive tổ chức và phân tích dữ liệu, Airflow điều phối kiểm định các đầu ra đã hoàn thành và Streamlit cung cấp giao diện trực quan. Phần TV2 tập trung vào tầng lưu trữ HDFS, MySQL và Java JDBC; các thành phần xử lý và phân tích được trình bày ở những chương tiếp theo.

## 2.2. Dữ liệu lớn và yêu cầu lưu trữ

Dữ liệu lớn (Big Data) trong phạm vi đồ án thể hiện ở quy mô tệp, số lượng bản ghi và sự đa dạng của dữ liệu. Bộ Hourly gồm 36 tệp ZIP, tương ứng sáu thông số quan trắc trong sáu năm. Tổng dung lượng nén được ghi trong manifest là 1.397.053.515 byte. Sau khi giải nén và đưa lên HDFS, riêng tầng Hourly chiếm 45.905.751.710 byte.

Bên cạnh dữ liệu đo theo giờ, hệ thống còn có hai tệp danh mục Site Listing và Monitor Listing, cùng sáu tệp Daily AQI theo năm. Đây là dữ liệu bổ trợ cần thiết để xác định vị trí trạm, thông số monitor và phân tích AQI ở cấp hạt/ngày. Các dữ liệu này không được gộp tùy tiện với dữ liệu Hourly vì chúng có độ phân giải và ý nghĩa nghiệp vụ khác nhau.

Các yêu cầu lưu trữ chính được xác định như sau:

- Tổ chức dữ liệu theo năm và mã thông số để dễ xác định phạm vi xử lý.
- Giữ nguyên tệp nguồn và các trường gốc; không làm sạch hoặc biến đổi dữ liệu trong bước nạp raw.
- Giữ các mã định danh ở dạng chuỗi để không mất số 0 ở đầu.
- Kiểm tra tính toàn vẹn của ZIP và CSV trước khi công bố dữ liệu lên HDFS.
- Ghi nhận đường dẫn, số lượng tệp, kích thước và trạng thái HDFS để có thể kiểm tra lại.
- Tách dữ liệu quan hệ khỏi dữ liệu Hourly, sau đó bàn giao qua JDBC theo hợp đồng dữ liệu chung.

## 2.3. Apache Hadoop và HDFS

Apache Hadoop là hệ sinh thái phục vụ lưu trữ và xử lý dữ liệu phân tán. Trong kiến trúc Hadoop, HDFS đảm nhiệm lưu trữ dữ liệu trên các DataNode, còn YARN quản lý tài nguyên và điều phối các ứng dụng xử lý. MapReduce là mô hình xử lý dữ liệu theo các giai đoạn Map và Reduce, thường được thực thi trên tài nguyên do YARN quản lý.

Trong đồ án, HDFS là thành phần lưu trữ trung tâm cho dữ liệu Hourly, metadata, Daily AQI và dữ liệu xuất từ JDBC. Các bước nạp dữ liệu của TV2 gọi lệnh HDFS thông qua Hadoop CLI. Việc xử lý bằng Pig ở TV3 sử dụng chế độ MapReduce; phần triển khai và kiểm chứng xử lý được trình bày tại Chương 5. Không lấy việc cài Hadoop làm bằng chứng rằng mọi dịch vụ YARN hoặc mọi loại job MapReduce đã được nghiệm thu trên máy TV2.

### 2.3.1. Kiến trúc HDFS

HDFS gồm hai vai trò chính:

- **NameNode:** quản lý không gian tên của hệ thống tệp, cấu trúc thư mục, metadata và thông tin vị trí các block.
- **DataNode:** lưu trữ các block dữ liệu thực tế và phục vụ thao tác đọc/ghi.

Một tệp lớn được chia thành các block để lưu trữ. HDFS có thể tạo nhiều bản sao block trên các DataNode khác nhau nhằm tăng khả năng chịu lỗi. Số bản sao được điều khiển bởi hệ số replication.

Môi trường TV2 được cấu hình HDFS cục bộ với địa chỉ mặc định là hdfs://localhost:9000. Các thư mục dữ liệu NameNode và DataNode được đặt dưới thư mục dữ liệu của người dùng WSL. Hệ số replication được đặt bằng 1, phù hợp với môi trường chỉ có một DataNode. Cấu hình này đáp ứng việc thử nghiệm lưu trữ và kiểm chứng luồng dữ liệu, nhưng không tạo ra khả năng chịu lỗi như một cụm nhiều DataNode.

### 2.3.2. Cấu trúc lưu trữ theo phân vùng

Dữ liệu Hourly được phân chia theo hai thuộc tính năm và mã thông số. Cấu trúc này giúp các bước sau có thể xác định dữ liệu cần đọc mà không phải quét toàn bộ thư mục:

- Dữ liệu Hourly: /air_quality/raw/hourly/year=YYYY/parameter_code=XXXXX/
- Dữ liệu Site và Monitor: /air_quality/metadata/
- Dữ liệu Daily AQI: /air_quality/raw/daily_aqi/year=YYYY/
- Dữ liệu xuất JDBC: /air_quality/jdbc/

Tên thư mục phân vùng được đặt rõ ràng theo year và parameter_code. Giá trị mã thông số được giữ dưới dạng chuỗi năm chữ số. Dữ liệu raw không bị thay đổi để phù hợp với truy vấn; các phép chuẩn hóa và chuyển đổi thuộc trách nhiệm của tầng xử lý phía sau.

## 2.4. MySQL trong quản lý dữ liệu quan hệ

MySQL là hệ quản trị cơ sở dữ liệu quan hệ được sử dụng để lưu các bảng dữ liệu bổ trợ có cấu trúc. So với dữ liệu Hourly có dung lượng lớn và được tổ chức thành các tệp theo năm/mã thông số, Site Listing, Monitor Listing và Daily AQI có quan hệ khóa rõ ràng, phù hợp để quản lý trong các bảng quan hệ.

Cơ sở dữ liệu được sử dụng có tên air_quality và gồm ba bảng:

| Bảng | Nội dung | Số bản ghi đã nạp |
|---|---|---:|
| aqs_sites | Danh mục trạm quan trắc | 20.994 |
| aqs_monitors | Danh mục monitor theo trạm và thông số | 370.090 |
| daily_aqi_by_county | AQI theo hạt và ngày | 1.955.380 |
| **Tổng** | | **2.346.464** |

Các khóa được thiết kế để nhận diện bản ghi:

- Site: state_code, county_code, site_number.
- Monitor: state_code, county_code, site_number, parameter_code, poc.
- Daily AQI: state_code, county_code, aqi_date.

Các trường mã được lưu dạng chuỗi để bảo toàn số 0 đầu. Trường ngày của Daily AQI được lưu dạng DATE; AQI và số trạm báo cáo được lưu dạng số nguyên không dấu. Những trường dữ liệu còn lại được nạp theo cấu trúc được tạo từ header nguồn. Chi tiết kiểu dữ liệu thực tế nằm trong script import_mysql.py.

## 2.5. Java JDBC và trao đổi dữ liệu

JDBC (Java Database Connectivity) là giao diện lập trình cho phép chương trình Java kết nối và thao tác với cơ sở dữ liệu quan hệ. Trong đồ án, Java JDBC được dùng để đọc dữ liệu từ MySQL và xuất thành CSV trên HDFS để Hive có thể tiếp nhận.

Chương trình sử dụng MySQL Connector/J làm driver kết nối. Tài khoản kết nối được giới hạn quyền SELECT trên cơ sở dữ liệu air_quality. Chương trình đọc lần lượt ba bảng, sử dụng truy vấn có thứ tự theo khóa và cơ chế đọc tuần tự với fetch size để hạn chế việc tải toàn bộ kết quả vào bộ nhớ.

Dữ liệu xuất được ghi theo UTF-8 và tuân thủ quy tắc CSV: trường được đặt trong dấu ngoặc kép, dấu ngoặc kép bên trong được nhân đôi và giá trị NULL được biểu diễn thành trường rỗng. Chương trình ghi vào tệp tạm trên HDFS, kiểm tra số bản ghi, sau đó mới đổi tên sang đường dẫn chính thức. Cách làm này hạn chế việc để lại tệp đích chưa hoàn chỉnh khi quá trình xuất thất bại.

Trong phiên bản mã nguồn hiện tại, TV2 sử dụng Java JDBC thay cho một job Sqoop. Vì vậy, báo cáo mô tả đúng công cụ đã được triển khai, không khẳng định nhóm đã chạy Sqoop. Nếu yêu cầu học phần bắt buộc sử dụng Sqoop, việc thay thế công cụ cần được giảng viên chấp thuận.

## 2.6. Kiến trúc tổng thể của hệ thống

Luồng dữ liệu tổng thể được tổ chức như sau:

~~~mermaid
flowchart TD
    A[US EPA AirData] --> B[Manifest và kiểm định ZIP/CSV]
    B --> C[WSL HDFS Raw Hourly]
    B --> D[CSV Site, Monitor, Daily AQI]
    D --> E[MySQL air_quality]
    E --> F[Java JDBC]
    F --> G[WSL HDFS JDBC]
    C --> H[Pig: kiểm định và làm sạch]
    H --> J[WSL HDFS Curated / Reject / Quality]
    K[Log các job] --> L[Flume]
    L --> M[WSL HDFS Logs]
    G --> S[Bàn giao và staging vào Docker volume]
    J --> S
    M --> S
    S --> N[Hive 4.0.1: dimension, fact, AQI và tổng hợp]
    N --> O[Parquet Dashboard Exports]
    O --> P[Streamlit Dashboard]
    Q[Airflow: nghiệm thu chỉ đọc] -. Kiểm định .-> J
    Q -. Kiểm định .-> M
    Q -. Kiểm định .-> N
    Q -. Kiểm định .-> O
    Q --> R[Evidence JSON và Markdown]
    Q -. REST API trạng thái .-> P
~~~

Trong sơ đồ, HDFS của WSL lưu dữ liệu raw, JDBC, curated, reject và log. Các đầu ra được bàn giao và staging sang Docker named volume để Hive TV4 thực hiện phân tích tại URI file:/air_quality. Do đó không khẳng định Hive đọc trực tiếp HDFS WSL. Hive tạo sáu view Parquet cốt lõi cho Streamlit. Airflow kiểm định độc lập HDFS, Hive, Parquet và Flume JSONL hiện hữu rồi ghi minh chứng; không điều phối lại các bước biến đổi trong lượt nghiệm thu ngày 16/12/2026.

Phạm vi đầu vào gồm 36 ZIP hourly giai đoạn 2020–2025, còn phạm vi Curated/Hive đã nghiệm thu gồm 18 phân vùng giai đoạn 2023–2025 với 89.363.969 bản ghi input/valid. Hai phạm vi này cần được phân biệt khi đọc sơ đồ và số liệu. Chi tiết DAG 5 task được trình bày ở Chương 7, kết quả thực nghiệm ở Chương 9.

## 2.7. Phiên bản công nghệ và nguyên tắc triển khai

Theo tài liệu triển khai và bằng chứng TV2, môi trường lưu trữ được xác nhận gồm Ubuntu 24.04 LTS trên WSL2, Temurin Java 8u514, Hadoop 3.3.6 và MySQL 8.0.46. Java JDBC sử dụng MySQL Connector/J 8.0.33. Các thành phần Flume, Pig, Hive, Tez, Airflow và Dashboard có phiên bản riêng theo từng thành viên; việc tương thích và nghiệm thu các thành phần đó được trình bày ở các chương tương ứng.

Một số nguyên tắc được áp dụng xuyên suốt:

1. **Không ghi đè dữ liệu raw:** tệp nguồn được giữ nguyên; nếu tệp đã tồn tại nhưng không khớp kích thước hoặc checksum thì dừng để điều tra.
2. **Kiểm tra trước khi công bố:** dữ liệu được ghi vào đường dẫn tạm, xác minh rồi mới đổi tên sang đường dẫn chính thức.
3. **Giữ nguyên khóa:** mã bang, mã hạt, mã trạm, mã thông số và POC được xử lý dưới dạng chuỗi.
4. **Tách nguồn và kết quả:** raw, JDBC, curated, reject, log và export Dashboard nằm ở các vùng lưu trữ khác nhau.
5. **Truy vết theo lượt chạy:** log ghi timestamp, run_id, job_id, component, file_name và trạng thái.
6. **Không coi trạng thái HEALTHY là bằng chứng dự phòng:** HDFS của TV2 có một DataNode và replication bằng 1; cần phân biệt kiểm tra block hợp lệ với khả năng phục hồi khi thiết bị lưu trữ hỏng.

## 2.8. Kết luận chương

Chương này đã trình bày cơ sở công nghệ và kiến trúc dữ liệu của đồ án. HDFS đảm nhiệm lưu trữ dữ liệu lớn theo cấu trúc phân vùng; MySQL quản lý các bảng danh mục và Daily AQI; Java JDBC thực hiện bàn giao dữ liệu quan hệ sang HDFS. Các nguyên tắc về bảo toàn dữ liệu nguồn, khóa định danh, kiểm tra checksum và truy vết theo lượt chạy tạo nền tảng cho các bước xử lý, phân tích và trực quan hóa ở những chương tiếp theo.

**Tài liệu kỹ thuật nội bộ:** [README dự án](../README.md), [Hướng dẫn lưu trữ TV2](../README_storage.md), [Data Contract](../00_Docs/DATA_CONTRACT.md), [Hướng dẫn cài đặt Hadoop](../02_Hadoop/INSTALLATION.md).
