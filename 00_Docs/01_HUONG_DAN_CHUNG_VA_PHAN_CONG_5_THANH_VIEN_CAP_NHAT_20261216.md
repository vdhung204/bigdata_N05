# Hướng dẫn chung và phân công N05 — cập nhật 16/12/2026

> **Tài liệu điều hành hiện hành.** Bản này thay thế các mốc tiến độ/trạng thái cũ trong hướng dẫn 15/12. Không xóa dữ liệu, log hoặc minh chứng lịch sử.
>
> **Phân biệt phạm vi:** dataset nguồn vẫn có 36 ZIP Hourly (6 mã × 6 năm, 2020–2025). Phạm vi Curated/Hive đã nghiệm thu hiện tại là **18 partition** (6 mã × 3 năm, 2023–2025). Không ghi 18 partition thành 36 partition đã xử lý.

## 1. Phạm vi và kết quả thực tế

- Nguồn: US EPA AQS qua AirData.
- 36 ZIP Hourly nguồn: 2020–2025; sáu mã 44201, 42401, 42101, 42602, 88101, 81102.
- Manifest TV1 ghi 1.397.053.515 byte ZIP. TV2 đã nạp dữ liệu Hourly raw lên HDFS; dữ liệu raw vẫn là bộ nguồn đầy đủ.
- Phạm vi TV3/TV4 đã chạy Curated/Hive: 2023–2025 × sáu mã = **18/18 partition**.
- Daily AQI là dữ liệu theo hạt/ngày, không phải monitor/giờ.

### 1.1 Kết quả TV3 → TV4

Run staging: 20261215T162455Z.

| Chỉ tiêu | Kết quả |
|---|---:|
| Curated partition | 18/18 |
| Curated part files | 229 |
| Quality CSV | 18 |
| Flume log | 18 |
| Input rows | 89.363.969 |
| Valid rows | 89.363.969 |
| Reject rows | 0 |
| Duplicate candidates | 0 |
| Reject part files | 0 |

Curated SHA-256 đã được xác minh. Không có reject part file vì quality summary ghi nhận 0 reject; không diễn giải đây là thiếu bước reject.

### 1.2 Kết quả TV4 bàn giao TV5

Host export: 11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z/

Sáu bộ Parquet cốt lõi:
1. dashboard_kpi
2. dashboard_station_map
3. dashboard_trend
4. dashboard_aqi_events
5. dashboard_data_quality
6. dashboard_pipeline_status

Tổng 14 part files: station map có 9 part; năm bộ còn lại mỗi bộ 1 part. Dung lượng khoảng 3,6 MB. Kiểm tra checksum 28/28 mục đạt.

**Giới hạn lưu trữ:** Hive 4.0.1 chạy bằng Docker Compose. Log ghi URI file:/air_quality và dữ liệu nằm trong named volume Docker. Compose chưa mount NameNode HDFS của WSL2. Chưa có bằng chứng Hive đọc trực tiếp HDFS TV2/TV3.

## 2. Phân công thành viên

| TV | Người phụ trách | Phạm vi chịu trách nhiệm | Chương | Trạng thái |
|---|---|---|---|---|
| TV1 | Vương Đức Hùng | EPA dataset, 36 ZIP nguồn, manifest, SHA-256, data dictionary, kiểm định nguồn | 1, 3 | Đã có manifest 36 ZIP và bộ dữ liệu nguồn. Phần kiểm định sâu theo dòng phải ghi đúng phạm vi có evidence; không tự ghi đã kiểm định sâu toàn bộ 36 file. |
| TV2 | Trần Thái Dương | HDFS, MySQL, Java JDBC, kiểm tra raw/metadata/JDBC, hỗ trợ tích hợp và ghép báo cáo | 2, 4 | Đã nạp 36 Hourly raw và 8 CSV bổ trợ; MySQL có 3 bảng; Java JDBC đã xuất dữ liệu. Không nạp lại chỉ để tạo minh chứng. |
| TV3 | Lê Thị Quỳnh Anh | Flume, log vận hành, Pig validate/clean/quality, Curated/Reject và bàn giao TV4 | 5 | Phạm vi TV4 stage/kiểm tra là 18 partition 2023–2025; 89.363.969 valid, 0 reject, 0 duplicate candidates; có 18 quality CSV và 18 Flume log. |
| TV4 | Đoàn Tiến Đạt | Hive 4.0.1 Docker Compose, DDL/partition, truy vấn, AQI, analytics, Data Contract, Parquet export | 6; tổng hợp bảng kiểm thử | Đã nghiệm thu 18/18 partition, 89.363.969 fact rows, sáu export Parquet và đối chiếu 14.326 sự kiện AQI. |
| TV5 | Nguyễn Duy Biền | Airflow DAG, preflight, orchestration, Streamlit Dashboard sáu trang, demo | 7, 8 | DAG 10 task, Dashboard sáu trang và P1 hardening đã có trong main. Còn kiểm thử Dashboard trên export 18 partition và Airflow end-to-end bằng dịch vụ thật. |

### 2.1 Review chéo

- TV1 sở hữu manifest, data dictionary và mô tả nguồn; TV2 đối chiếu đường dẫn, dung lượng và số dòng nạp.
- TV2 sở hữu HDFS/MySQL/JDBC; TV3–TV5 không tự ý nạp lại hoặc thay đổi raw trên máy TV2.
- TV3 sở hữu Flume/Pig và logic Curated/Reject; TV4 xác nhận schema/khả năng đọc.
- TV4 sở hữu DDL/HiveQL, phép tổng hợp, đơn vị, kết quả và Data Contract; TV5 xác nhận ứng dụng đọc đúng.
- TV5 sở hữu DAG/Dashboard; các thành viên còn lại cung cấp entrypoint, dữ liệu và điều kiện tiền đề.
- TV2 hợp nhất báo cáo, không viết thay kết quả chuyên môn của người khác.

## 3. Phân công chương báo cáo

| Chương | Người viết chính | Review chéo |
|---|---|---|
| 1 — Bối cảnh, bài toán, mục tiêu, phạm vi | TV1 | TV4 rà tính nhất quán với phân tích |
| 2 — Tổng quan AQS, Hadoop và công nghệ | TV2 | TV3 rà mô tả công cụ xử lý |
| 3 — Dataset, cách tải, cấu trúc, chất lượng | TV1 | TV2 đối chiếu manifest/số liệu |
| 4 — HDFS, MySQL, Java JDBC | TV2 | TV1 đối chiếu nguồn/metadata |
| 5 — Flume, Pig, làm sạch và chuẩn hóa | TV3 | TV2 rà đường dẫn; TV4 rà schema |
| 6 — Hive, truy vấn, phân tích và AQI | TV4 | TV3 rà schema; TV5 rà Data Contract |
| 7 — Apache Airflow và điều phối | TV5 | TV4 rà dependency đầu ra |
| 8 — Dashboard và hướng dẫn sử dụng | TV5 | TV4 xác nhận số liệu/tên view |
| 9 — Kiểm thử, kết quả, đánh giá | Mỗi người viết kết quả phần mình; TV4 tổng hợp bảng kiểm thử | Cả nhóm duyệt |
| Kết luận | TV1 soạn bản đầu; cả nhóm thống nhất | TV2 biên tập |
| Tài liệu tham khảo | Mỗi người cung cấp nguồn phần mình | TV1 rà nguồn dataset; TV2 chuẩn hóa |
| Slide/demo | Mỗi người 1–2 slide phần mình; TV5 ghép demo giao diện | Cả nhóm |

## 4. Trạng thái theo thành phần

| Thành phần | Đã có | Còn thiếu / giới hạn |
|---|---|---|
| TV1 Dataset | 36 ZIP nguồn, manifest, SHA-256, data dictionary | Không khẳng định kiểm định sâu theo dòng cả 36 ZIP nếu chưa có evidence |
| TV2 HDFS/JDBC | 36 Hourly raw, CSV bổ trợ, 3 bảng MySQL, Java JDBC, log kiểm tra | HDFS single DataNode; audit 16/12 ghi 18 under-replicated blocks, 0 corrupt/missing. Không coi là cluster HA |
| TV3 Flume/Pig | 18 partition trong phạm vi 2023–2025, 229 curated part files, 18 quality, 18 Flume logs | Không ghi đã xử lý đủ 36 partition 2020–2025 |
| TV4 Hive | 18/18 partition, 89.363.969 fact rows, 6 Parquet export, 14.326 AQI events đối chiếu | Chưa chứng minh Hive đọc trực tiếp HDFS WSL2; dữ liệu nằm trong Docker volume |
| TV5 Airflow | DAG 10 task, scope sample/sample_pm, preflight, P1 hardening và kiểm thử mã nguồn/mock | Chưa chạy full 18 partition qua DAG; chưa có end-to-end thật toàn tuyến; chưa có retry Flume thật |
| TV5 Dashboard | 6 trang, đọc CSV/Parquet, hỗ trợ Parquet multipart | Chưa nghiệm thu trên export 18 partition; publisher đang yêu cầu 8 view trong khi TV4 bàn giao 6 view cốt lõi |
| Báo cáo | Có phân công chương và tài liệu chuyên môn | TV2 đồng bộ số liệu, ảnh/log, giới hạn, phiên bản và phát hành bản master |

## 5. Quy chuẩn môi trường

- Mỗi người chỉ cài công cụ cần cho vai trò; không bắt cả nhóm cài toàn bộ Hadoop stack.
- Không cài Python package vào Python hệ thống; dùng venv riêng cho Dashboard và Airflow.
- Không commit ZIP/CSV nguồn lớn, JAR tải ngoài, mật khẩu, token hoặc Parquet lớn.
- Không format NameNode đã có dữ liệu; không chạy docker compose down -v nếu cần giữ named volume.
- Mỗi lần chạy phải có run ID, đường dẫn output, exit code, log và số liệu đối chiếu.
- Không dùng log cũ, mock hoặc fixture làm bằng chứng cho lần chạy thật mới.

| Thành viên | Công cụ chính | Không bắt buộc |
|---|---|---|
| TV1 | Trình duyệt, Python kiểm định, Git/Excel | Hadoop, MySQL, Pig, Hive, Airflow |
| TV2 | Ubuntu/WSL2, Java 8, Hadoop 3.3.6, MySQL 8.0.46, Connector/J 8.0.33 | Flume/Pig/Hive/Airflow nếu chạy trên host khác |
| TV3 | Java 8, Hadoop client 3.3.6, Flume 1.11.0, Pig 0.18.0 | MySQL Server, Hive, Airflow nếu chỉ nhận dữ liệu |
| TV4 | Docker Desktop, Compose v2, Hive 4.0.1 image | Hive/Tez/Java native trên host chỉ để chạy TV4 |
| TV5 | Python venv, Airflow 3.4.0/Python 3.11 theo constraints, Streamlit, Plotly, PyDeck | MySQL, Hive, Pig nếu chỉ phát triển Dashboard |

Dashboard hiện dùng PyDeck; không ghi Folium là thư viện bản đồ đang dùng nếu mã nguồn không dùng Folium.

## 6. Khôi phục môi trường Dashboard trên Ubuntu/WSL2

Kết quả chạy bằng Python 3.12.3 không có pandas **chưa phải lỗi Parquet hoặc lỗi Dashboard**. Chỉ là Python đó chưa cài dependencies. Từ gốc repo:

~~~bash
cd ~/bigdata_N05_tv2_full_review
python3 -m venv 09_Dashboard/.venv-linux
source 09_Dashboard/.venv-linux/bin/activate
python -m pip install --upgrade pip
python -m pip install -r 09_Dashboard/requirements-lock.txt
python -m pip check
python -c "import pandas, pyarrow, streamlit, plotly; print('DASHBOARD_DEPS_OK')"

export AQ_DASHBOARD_DATA_DIR="$PWD/11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z"
cd 09_Dashboard
python -m unittest discover -s tests -v
python -m streamlit run app.py
~~~

Lệnh tạo venv riêng và cài thư viện Dashboard, không thay đổi Python hệ thống hoặc môi trường Hadoop/Pig. Nếu venv không tạo được, kiểm tra gói venv tương ứng với Python đang dùng.

### Cách nhận export

- Nếu TV5 chạy cùng máy có export, trỏ AQ_DASHBOARD_DATA_DIR tới thư mục sáu view ở trên.
- Nếu TV5 ở máy khác, chuyển đủ sáu thư mục Parquet qua kênh chia sẻ đã thống nhất và kiểm tra checksum trước khi chạy.
- Không giả định TV5 có thể đọc trực tiếp Docker named volume hoặc HDFS.
- Kiểm tra đủ sáu trang, mã địa lý có số 0 đầu, filter, chart và CSV download; lưu ảnh/log và số dòng thực tế.
- dashboard_trend_detail và dashboard_aqi_daily là hai view mở rộng, chưa có trong lần bàn giao sáu view này. Thiếu hai view mở rộng không được làm hỏng sáu view cốt lõi.

## 7. Giới hạn Airflow hiện tại

DAG epa_air_quality_pipeline có 10 task: validate_input, preflight, upload_raw_hdfs, jdbc_import, pig_clean, verify_flume_logs, hive_load, hive_analysis, validate_outputs, export_dashboard.

- Scope trong DAG chỉ gồm sample và sample_pm.
- full chỉ được kiểm tra ở manifest/raw TV2; không phải DAG full end-to-end.
- Flume agent chạy độc lập, không chạy daemon trong BashOperator.
- Preflight cần HDFS, MySQL reader, Connector/J, Beeline/HiveServer2, Pig, Flume agent/spool và executable trên worker.
- Publisher hiện khai báo 8 export, trong khi TV4 đã bàn giao 6 export cốt lõi. TV5 phải sửa quy ước sáu bắt buộc + hai tùy chọn, hoặc tạo đủ hai export mở rộng trước khi bắt buộc chúng.
- Publisher mặc định lấy file qua HDFS dfs -get; TV4 hiện ghi trong Docker volume local. Phải thống nhất cách chuyển file từ host/volume sang Airflow worker; không giả định Parquet đã có trên HDFS.
- Chỉ đánh dấu end-to-end khi có DAG run thật, task log thật, run ID thống nhất, output Hive và Dashboard đọc đúng export của run đó.
- Cần lưu xác nhận giảng viên nếu Airflow thay Oozie hoặc Java JDBC thay Sqoop trong trường hợp công cụ gốc là bắt buộc.

## 8. Điều kiện bàn giao

| Người gửi → người nhận | Bắt buộc gửi | Điều kiện nhận |
|---|---|---|
| TV1 → TV2/TV3/TV4 | Manifest 36 ZIP, checksum, data dictionary, quality report, link nguồn | Số file/size/hash đối chiếu được; chỉ rõ phạm vi kiểm định sâu |
| TV2 → TV3/TV4/TV5 | HDFS paths, raw, 3 CSV JDBC, số dòng, log, cách truy cập | Đọc được dữ liệu; không chia sẻ password/token |
| TV3 → TV4/TV5 | Curated/reject/quality/log, schema, partition, row counts, checksum, run ID | 18 partition đúng phạm vi; input = valid + reject; evidence thật |
| TV4 → TV5 | 6 Parquet export, schema, kiểu, đơn vị, số dòng, checksum, cách chuyển file | Đọc được đủ 6 view; xác định rõ Docker volume hay HDFS |
| TV5 → cả nhóm | DAG, requirements, Dashboard, hướng dẫn, test, Graph/Grid, log | Dashboard đọc export mới; live integration phân biệt rõ với mock |
| TV1–TV5 → TV2 | Chương báo cáo, hình/bảng, nguồn, log, hạn chế | Tác giả xác nhận nội dung; số liệu truy về evidence |

## 9. Việc tiếp theo

1. TV2/TV5 dựng venv Dashboard, cài requirements-lock, chạy test; kiểm tra schema và row count sáu Parquet.
2. TV5 đồng bộ publisher sáu view cốt lõi + hai view tùy chọn và cơ chế lấy file từ host Docker.
3. TV5 nghiệm thu sáu trang Dashboard với export 18 partition; lưu ảnh, CSV và kết quả lọc.
4. TV5/TV2 chốt máy tích hợp, cấu hình preflight, chạy DAG sample/sample_pm bằng dịch vụ thật; thử retry Flume có kiểm soát.
5. TV4 rà tài liệu Hive/18 partition; TV3 xác nhận bàn giao; TV1 xác nhận mô tả dataset nguồn.
6. TV2 cập nhật báo cáo cuối và bảng kiểm thử; cả nhóm đọc chéo.
7. Chỉ sau kiểm thử mới tạo PR vào main; không force-push hoặc xóa nhánh cũ.

## 10. Không tự ý thực hiện

- Không hdfs namenode -format trên HDFS đang có dữ liệu.
- Không docker compose down -v nếu cần giữ dữ liệu Hive.
- Không xóa /air_quality, curated/reject, quality, Flume logs hoặc evidence cũ trước khi sao lưu/đối chiếu.
- Không chạy lại ingestion/Pig/Hive trên target đã tồn tại; script có chủ đích từ chối ghi đè.
- Không push Parquet/raw ZIP lớn, mật khẩu hoặc token lên Git.
- Không báo 36/36 Curated hoặc Airflow full thành công dựa trên 18 partition và kiểm tra manifest.

## 11. Tài liệu chuẩn

- [Data Contract](DATA_CONTRACT.md)
- [Dataset TV1](../README_dataset.md)
- [Storage TV2](../README_storage.md)
- [Processing TV3](../README_processing.md)
- [Hive TV4](../07_Hive/README.md)
- [Airflow TV5](../08_Airflow/README.md)
- [Dashboard TV5](../09_Dashboard/README.md)
- [Evidence TV4](../10_Evidence/TV4/README.md)
- [Evidence TV5](../10_Evidence/TV5/README.md)
- [Quy trình báo cáo](03_QUY_TRINH_VIET_VA_TONG_HOP_BAO_CAO_CAP_NHAT_20261216.md)
- [Kế hoạch tích hợp](02_KE_HOACH_TICH_HOP_VA_NGHIEM_THU_CAP_NHAT_20261216.md)
