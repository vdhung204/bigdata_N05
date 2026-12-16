# Điều phối EPA AQS bằng Airflow — TV5

**Phân công tích hợp:** TV5 là tác giả/chủ trì mã nguồn DAG, task, preflight và retry policy. TV2 là người triển khai, cấu hình dependency và trực tiếp chạy thử/tích hợp DAG trên máy SUN sau khi hoàn tất phần TV3/TV4; TV5 phối hợp sửa code và xác nhận kết quả. TV3/TV4 hỗ trợ xử lý lỗi thuộc Flume/Pig/Hive. Không ghi TV5 đã nghiệm thu live E2E chỉ dựa trên DAG code hoặc mock test.

DAG epa_air_quality_pipeline có 10 task và chạy thủ công với hai scope:
- sample: PM2.5 năm 2020.
- sample_pm: PM2.5 và PM10 năm 2020.

Cả hai scope dùng các tệp bổ trợ. DAG không hỗ trợ full 18 partition hiện tại. Kiểm tra manifest/raw full của TV2 không phải bằng chứng TV3/Hive/Dashboard đã xử lý full. Mỗi lần chỉ cho phép một DAG run hoạt động trên cùng Airflow.

## 1. Cài đặt trên Ubuntu/WSL2

Airflow dùng Python 3.11 riêng theo constraints. Không cài Airflow vào Python hệ thống hoặc dùng chung venv với Dashboard.

~~~bash
python3.11 -m venv "$HOME/.venvs/n05-airflow"
source "$HOME/.venvs/n05-airflow/bin/activate"
python -m pip install -r 08_Airflow/requirements/requirements.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.11.txt
python -m pip check
export AIRFLOW_HOME="$HOME/.local/state/n05-airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/08_Airflow/dags"
airflow db migrate
airflow dags list --local
airflow dags list-import-errors --local
airflow tasks list epa_air_quality_pipeline
~~~

## 2. DAG hiện tại

Task theo thứ tự:

1. validate_input
2. preflight
3. upload_raw_hdfs
4. jdbc_import
5. pig_clean
6. verify_flume_logs
7. hive_load
8. hive_analysis
9. validate_outputs
10. export_dashboard

Preflight kiểm tra executable, Java/Javac/Pig, Hadoop CLI/HDFS, MySQL reader và số dòng ba bảng, Connector/J, Beeline/HiveServer2, thư mục spool và tiến trình Flume agent.

Không trigger scope full. Chỉ trigger sample hoặc sample_pm sau khi kiểm tra target chưa tồn tại và các dịch vụ thật đã sẵn sàng.

## 3. Điều kiện máy tích hợp

Worker cần:
- Java/Javac, Hadoop CLI/HDFS, Pig, Beeline.
- MySQL reader, Connector/J và ba bảng đã nạp.
- HiveServer2 trả lời SELECT 1.
- Flume agent chạy độc lập, dùng đúng spool và HDFS sink.
- AQ_RUN_ID thống nhất qua các bước; không đọc log cũ.
- Curated/reject target của sample chưa tồn tại; script TV3 từ chối ghi đè.

Không đặt lệnh khởi chạy Flume daemon trong BashOperator. Agent chạy độc lập trên worker.

## 4. Cấu hình và trigger

~~~bash
cp -n 08_Airflow/pipeline.env.example "$HOME/n05_pipeline.env"
export AQ_PIPELINE_ENV="$HOME/n05_pipeline.env"
# Điền PATH, JDBC, spool Flume, HIVE_BEELINE_URL theo máy tích hợp.
airflow standalone
~~~

Trong UI, trigger DAG với config scope=sample hoặc scope=sample_pm. Trước đó phải chuẩn bị MySQL, JDBC reader, Connector/J, HDFS, HiveServer2 và Flume agent. Preflight không thay thế bước cấu hình dịch vụ.

## 5. Task và đầu ra

| Task | Công việc |
|---|---|
| validate_input | Kiểm tra manifest theo scope đã chọn |
| preflight | Kiểm tra các executable/dịch vụ; không chạy job dữ liệu |
| upload_raw_hdfs | Gọi ingestion TV2; sample_pm thêm PM10 2020 |
| jdbc_import | Gọi Java JDBC wrapper; MySQL đã được chuẩn bị trước |
| pig_clean | Gọi Pig validate/clean/quality và publish handoff |
| verify_flume_logs | Xác minh JSONL đã đóng, đúng run ID; có retry |
| hive_load | Tạo/kiểm tra schema Hive, nạp JDBC và AQI |
| hive_analysis | Chạy HiveQL và xuất dữ liệu Dashboard |
| validate_outputs | Kiểm tra kết quả mẫu theo scope |
| export_dashboard | Công bố bundle Dashboard của đúng run: sáu view cốt lõi bắt buộc, hai view mở rộng optional |

## 6. Handoff Dashboard TV4 → TV5

### 6.1 Sáu view cốt lõi bắt buộc, hai view mở rộng tùy chọn

Publisher đã được đồng bộ theo hợp đồng TV4:
- Sáu view bắt buộc: dashboard_kpi, dashboard_station_map, dashboard_trend, dashboard_aqi_events, dashboard_data_quality, dashboard_pipeline_status.
- Hai view tùy chọn: dashboard_trend_detail và dashboard_aqi_daily. Nếu được cung cấp, publisher vẫn kiểm tra tệp không rỗng; nếu chưa có thì không làm hỏng sáu trang cốt lõi.

Kiểm thử publisher nằm tại 08_Airflow/tests/test_publish_dashboard.py. Bộ sáu view TV4 run 20261215T162455Z được chấp nhận; thiếu một view cốt lõi hoặc có view optional rỗng sẽ bị từ chối.

### 6.2 Nguồn Parquet: thư mục local hoặc HDFS

Hive TV4 hiện ghi vào Docker named volume local (URI file:/air_quality), sau đó TV2 xuất Parquet ra thư mục host. Không tuyên bố các Parquet này có sẵn trên HDFS.

Để publisher đóng gói một thư mục host đã được chuyển và xác minh, đặt AQ_DASHBOARD_SOURCE_DIR trỏ tới thư mục chứa các view; publisher copy sáu view bắt buộc và các view optional nếu có, sau đó validate trước khi công bố theo AQ_RUN_ID. Nếu không đặt biến này, publisher giữ cách lấy từ HDFS /air_quality/output/dashboard. Có thể tiếp tục dùng AQ_DASHBOARD_EXPORT_SCRIPT cho adapter riêng, nhưng không đặt đồng thời với AQ_DASHBOARD_SOURCE_DIR.

Với Dashboard chạy trực tiếp trên export TV4 hiện tại, đặt AQ_DASHBOARD_DATA_DIR tới 11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z. Đây là handoff TV4 độc lập; không coi nó là output của một Airflow DAG run sample.

### 6.3 Phạm vi full vẫn chưa được điều phối bằng DAG

DAG enum chỉ có sample/sample_pm. TV4 đã nghiệm thu 18 partition thủ công/qua runner TV4, nhưng không đồng nghĩa Airflow đã điều phối 18 partition. Không trigger full qua DAG hiện tại. Muốn mở rộng DAG cần thiết kế lịch 18 tổ hợp năm/mã, run ID, log, retry, kiểm tra target và tiêu chí tổng hợp.

## 7. Kiểm thử

Các kiểm thử không cần cụm thật:

~~~bash
python -m unittest discover -s 02_Hadoop/tests -v
python -m unittest discover -s 08_Airflow/tests -v
python -m unittest discover -s 09_Dashboard/tests -v
~~~

Chỉ đánh dấu preflight/live E2E đạt khi các dịch vụ thật đang hoạt động. Retry Flume thật phải lưu trạng thái up_for_retry, lần retry thành công và log HDFS đúng run ID. JSONL giả lập chỉ là mock/stub test.

## 8. Minh chứng phải lưu

Dưới 10_Evidence/TV5:
- DAG parse/import errors.
- Preflight log.
- Graph/Grid và task logs.
- Run ID và exit code.
- HDFS input/output listing, Hive row counts.
- Log Flume agent thật và bằng chứng retry.
- Đường dẫn export, checksum và Dashboard screenshots.
- Thời gian xử lý và lỗi gặp phải.

Không ghi "Airflow end-to-end hoàn thành" khi chỉ có unit test, DAG parse hoặc mock dịch vụ.
