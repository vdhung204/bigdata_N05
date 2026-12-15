> **Trạng thái TV2 cập nhật 16/12/2026:** 36 Hourly raw và 8 CSV bổ trợ đã được nạp trên HDFS; ba bảng MySQL và Java JDBC đã có minh chứng. Raw 36 file không đồng nghĩa Curated/Hive đã xử lý 36 partition. Phạm vi TV3/TV4 đã nghiệm thu là 18 partition trong các năm 2023–2025. Không nạp lại hoặc xóa target đã nghiệm thu chỉ để tạo log mới. HDFS audit là single DataNode; ghi rõ giới hạn này, không gọi là cluster HA.
>
# TV2 — HDFS, MySQL và Java JDBC (09/12/2026)

Đọc [README Dataset TV1](README_dataset.md) và [Data contract](00_Docs/DATA_CONTRACT.md) trước. Đây là bộ chạy lại dựa trên kết quả TV2 đã thực hiện; bản portable mới chưa được kiểm thử end-to-end với Hadoop/MySQL. Không thay mã nguồn TV1 và không thay đổi dữ liệu raw. Mỗi người chạy trên máy mình; `localhost` là máy đang chạy, không phải laptop TV2.

## Chọn cách chạy

- TV3: Ubuntu/Linux + Java/Hadoop; chạy chế độ mẫu để có PM2.5 năm 2020 và 8 CSV bổ trợ, rồi Flume/Pig. Chỉ full khi đủ dung lượng và đã chốt schema.
- TV4: dùng Hive 4.0.1 trong Docker Compose theo [runbook TV4](07_Hive/docker/README.md); host cần Docker Desktop + Compose v2, không cần cài Hive/Tez/Java native. Nhận 3 CSV JDBC và gói curated/quality/log đã xác minh rồi stage vào named volume `/air_quality` trong container. Compose hiện không mount NameNode WSL2; log `file:/air_quality` cho thấy đây là filesystem volume Docker, chưa phải Hive đọc trực tiếp HDFS. Không cần cài MySQL nếu chỉ đọc file.
- TV5: Airflow/Streamlit trong môi trường riêng; bắt đầu với export mẫu do TV4 cung cấp, không cần tải full raw nếu chỉ làm UI. Máy chạy DAG toàn tuyến cần các công cụ được gọi; không phụ thuộc laptop TV2 bật liên tục.
- TV2: full đã chạy bằng mã cũ; không chạy lại chỉ để đóng gói. Bản portable này dành cho máy mới và kiểm thử tích hợp; không ghi đè raw. Các file đã tồn tại chỉ được kiểm tra kích thước đối với hourly, SHA-256 nội dung với bổ trợ; không đánh đồng skip với kiểm định sâu.

## Môi trường (Linux/WSL2)

Windows CMD: `wsl -d Ubuntu-24.04` (hoặc distro thực tế). Các lệnh Hadoop/JDBC dưới đây chạy trong Ubuntu, từ gốc repo. Java 8 Temurin 8u514, Hadoop 3.3.6, MySQL 8.0.46, Connector/J 8.0.33 đã chạy trên TV2; Python 3.12 hệ thống Ubuntu cho script chuẩn thư viện, Python 3.11 riêng nếu TV5 cần. Flume 1.11.0/Pig 0.18.0 chạy theo môi trường TV3. **Hive TV4 chạy trong Docker Desktop/Compose**, không dùng Hive native trên TV2 làm chuẩn; xem `07_Hive/docker/README.md`.

Cài wget/unzip/SSH/rsync/Python trên Ubuntu; cài Java và Hadoop theo phiên bản trên. Đặt JAVA_HOME, HADOOP_HOME, HADOOP_CONF_DIR và PATH; tạo SSH key cho localhost nếu dùng start-dfs.sh. Mẫu XML trong `02_Hadoop/conf/` dùng user.home, chỉ áp dụng cho cluster mới; không ghi đè cấu hình cluster đã chạy. Cài MySQL Server và JAR Connector/J theo phiên bản trên nếu thực hiện JDBC. Xem [hướng dẫn cài đặt chi tiết](02_Hadoop/INSTALLATION.md) và trang tải chính thức: https://hadoop.apache.org/releases.html ; https://adoptium.net/ ; https://dev.mysql.com/downloads/connector/j/ . Chỉ format NameNode khi tạo cluster mới, tuyệt đối không format cluster hiện có.

```bash
java -version; hadoop version; python3 --version
start-dfs.sh
jps
hdfs dfsadmin -report
cp 02_Hadoop/config.env.example "$HOME/aq_n05.env"
# Sửa AQ_DATA_ROOT nếu cần; data phải nằm trên ổ đủ dung lượng thực.
source "$HOME/aq_n05.env"
bash 02_Hadoop/scripts/run_ingestion.sh sample
# Khi sẵn sàng, chạy đủ 36 ZIP + 8 bổ trợ:
# bash 02_Hadoop/scripts/run_ingestion.sh full
```

Sample mặc định PM2.5 2020 (~2.08 GB CSV) + 8 ZIP bổ trợ (~325 MB CSV); full ~46.23 GB dữ liệu raw, nên có ít nhất 60 GiB trống trước khi tải/nạp, còn cần dung lượng cho curated, Hive và MySQL. Kiểm tra cả ổ chứa data root và ổ chứa HDFS VHDX/DataNode; chương trình kiểm tra data root nhưng không đo được ổ khác. Có thể chọn sample khác qua `bootstrap_data.py --scope sample --year 2025 --code 42101`; `verify_outputs.sh sample` chỉ áp dụng sample mặc định. Các ZIP được đối chiếu SHA-256 và byte theo manifest TV1; nếu EPA cập nhật file, dừng và báo TV1, không đổi hash để ép chạy. Full không bắt buộc tải lại file có sẵn đúng checksum. Không xóa file HDFS khi chạy lại. Không chạy song song 2 lần ingestion trên cùng target.

## MySQL/JDBC (chỉ máy cần thực hiện luồng quan hệ)

```bash
sudo service mysql start
sudo mysql -e "CREATE DATABASE IF NOT EXISTS air_quality CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"
python3 -u 03_MySQL/import_mysql.py
bash 04_JDBC/setup_reader.sh
bash 04_JDBC/run_jdbc_logged.sh
```

`import_mysql.py` có bước sudo và tạo bảng staging; đây là bước bootstrap, không đặt trực tiếp trong DAG không tương tác. Tài khoản reader chỉ SELECT; mật khẩu tại `$HOME/.config/air_quality/jdbc_password` quyền 600 hoặc biến môi trường AQ_JDBC_PASSWORD, không commit. JAR mặc định `~/bigdata-install/jdbc/mysql-connector-j-8.0.33.jar` hoặc AQ_JDBC_JAR. Java chỉ kết nối MySQL localhost (TLS tắt cho môi trường cục bộ). MySQL giữ khóa chuỗi, NULL trường thiếu, Daily AQI có date/int. Nếu đã có bảng đúng count, importer bỏ qua (không kiểm chứng từng giá trị); Java bỏ qua HDFS target đã có, wrapper kiểm tra lại số dòng CSV và header trước khi báo thành công. Không xóa target đã nghiệm thu để retry; nếu sai, điều tra và lưu bản cũ trước khi sửa. Không chạy nhiều job ghi cùng target.

## Log và kiểm tra

`AQ_LOG_SPOOL` chứa JSONL đóng file, TV3 cấu hình Flume spooling directory source đọc ở đó. Log chứa timestamp/run_id/job_id/component/file_name/status/counts/message. `verify_outputs.sh` trả exit code khác 0 nếu thiếu file/size hoặc HDFS không HEALTHY. `10_Evidence/TV2/` chứa bằng chứng chạy thật được copy từ máy TV2 sau khi kiểm tra bí mật; README không thay thế bằng chứng.

TV2 đã xác minh 36 ZIP, header, kích thước/checksum HDFS; 10 file kiểm định sâu theo mẫu. Không cần quét lại 26 file chỉ để báo cáo. Tổng Hourly chưa đếm đủ dòng. MySQL và JDBC 3 bảng khớp 2.346.464 dòng, kiểm tra nội dung mẫu. Chưa có kết quả full Pig/Hive/Airflow/Dashboard.

### Bàn giao nhanh output JDBC cho TV4 (tùy chọn)

Trên máy TV2 (Ubuntu), có thể xuất riêng 3 CSV JDBC (~330 MB), không xuất Hourly 46 GB. Tạo thư mục mới để không ghi đè bản cũ:

```bash
DEST="$HOME/n05_jdbc_share_$(date +%Y%m%d_%H%M%S)"
mkdir "$DEST"
hdfs dfs -get "/air_quality/jdbc/*.csv" "$DEST/"
(cd "$DEST" && sha256sum *.csv > SHA256SUMS && zip "$DEST.zip" *.csv SHA256SUMS)
```

TV2 tự gửi ZIP qua Drive/ổ dùng chung; chưa có link chia sẻ thật. Người nhận giải nén và kiểm `SHA256SUMS`. Với TV4, đặt thư mục `n05_jdbc_input` cạnh repo; Docker Compose mount read-only và `run_in_docker.sh` tự kiểm checksum/copy CSV vào named volume `/air_quality/jdbc/` (xem `07_Hive/docker/README.md`), không chạy `hdfs dfs -put` trên host cho bước này. TV5 nhận Parquet từ gói `11_Results/TV4_DASHBOARD_PM25_2020.zip` hoặc từ thư mục được copy ra host bằng `docker cp`; không cần MySQL chỉ để phát triển giao diện.

### Run ID dùng chung khi tích hợp
Airflow đặt biến môi trường `AQ_RUN_ID` bằng run_id của DAG cho các task TV2, TV3, TV4; mỗi file log có `job_id` duy nhất độc lập. Nếu chạy tay và không đặt biến này, script tự tạo run_id. TV3/TV5 phải xác minh log của đúng run_id, không dùng log cũ. Các file log hoàn chỉnh được đưa vào spool sau khi đóng.
