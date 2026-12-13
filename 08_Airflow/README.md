# Điều phối EPA AQS bằng Airflow

DAG `epa_air_quality_pipeline` chạy thủ công. Phạm vi mặc định `sample` gồm PM2.5 năm 2020 và 8 tệp bổ trợ. Phạm vi `full` gồm 36 tệp hourly và 8 tệp bổ trợ. Mỗi lần chỉ có một DAG run hoạt động trên cùng Airflow. Tránh chạy tay các lệnh ghi vào cùng đích HDFS trong lúc DAG đang chạy. [Hợp đồng dữ liệu](../00_Docs/DATA_CONTRACT.md)

## Cài đặt và kiểm tra trên Ubuntu/WSL2

Chạy từ gốc repo. Tạo môi trường riêng bằng Python 3.11. Nếu dùng `uv`, có thể thay lệnh tạo môi trường bằng `uv venv --seed --python 3.11 "$HOME/.venvs/n05-airflow"`.

```bash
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
airflow tasks test epa_air_quality_pipeline validate_input 2026-12-09T00:00:00Z
AQ_SCOPE=full bash 08_Airflow/scripts/run_step.sh validate_input
```

Cả hai lệnh kiểm tra manifest đọc thông tin cấu trúc, kích thước khai báo, trạng thái và SHA-256 trong manifest. Ingestion dùng manifest để tải hoặc dùng lại ZIP, kiểm tra SHA-256 thực tế rồi kiểm tra output HDFS.

## Kết nối máy tích hợp

Chuẩn bị Java/Hadoop và MySQL/JDBC theo [README của TV2](../README_storage.md). Khởi động Flume agent riêng. Worker phải truy cập được repo, công cụ trên `PATH`, HDFS và thư mục cấu hình. Khi Airflow chạy ngoài shell hiện tại, cung cấp các biến môi trường bên dưới trên worker.

```bash
cp -n 08_Airflow/pipeline.env.example "$HOME/n05_pipeline.env"
export AQ_PIPELINE_ENV="$HOME/n05_pipeline.env"
# Điền đường dẫn đã chốt với TV3 và TV4 vào n05_pipeline.env.
airflow standalone
```

Trong UI, bật DAG và chọn **Trigger DAG** với `{"scope": "sample"}`. Chỉ chọn `full` sau khi kiểm tra mẫu, chốt cấu hình downstream và có đủ dung lượng. Giữ file env, mật khẩu và tài khoản JDBC ngoài Git. Các adapter chạy từ gốc repo, nhận `AQ_SCOPE` và `AQ_RUN_ID` qua môi trường, và trả mã khác 0 nếu chưa đạt. Tác vụ không tự khởi động dịch vụ.

| Task | Điều kiện chạy và đầu ra |
|---|---|
| `validate_input` | Kiểm tra manifest theo phạm vi đã chọn. |
| `upload_raw_hdfs` | Gọi `run_ingestion.sh` của TV2. Ingestion xác minh ZIP và kiểm tra HDFS. |
| `jdbc_import` | Gọi `run_jdbc_logged.sh` của TV2. MySQL đã nạp, JDBC reader đã thiết lập. |
| `verify_flume_logs` | Đọc các tệp JSONL đã đóng qua `AQ_FLUME_LOG_GLOB`. Chờ đủ log `SUCCESS` của từng ZIP trong scope và một job JDBC, đều có đúng `AQ_RUN_ID` và có `job_id`. Thống nhất glob với TV3 theo cấu trúc sink thực tế. Task đọc log có 5 retry, cách nhau 1 phút. |
| `pig_clean` | `AQ_PIG_CLEAN_SCRIPT` tạo curated, reject và thống kê theo hợp đồng TV3/TV4. |
| `hive_load` | `AQ_HIVE_LOAD_SCRIPT` nạp hoặc xác minh bảng và partition Hive. |
| `hive_analysis` | `AQ_HIVE_ANALYSIS_SCRIPT` chạy phân tích và chuẩn bị các view. |
| `validate_outputs` | Gọi `verify_outputs.sh` rồi `AQ_HIVE_VALIDATE_SCRIPT` kiểm tra schema, số liệu và đơn vị. |
| `export_dashboard` | `AQ_DASHBOARD_EXPORT_SCRIPT` ghi 6 file theo [hướng dẫn Dashboard](../09_Dashboard/README.md) vào `AQ_DASHBOARD_EXPORT_DIR` mà task cấp. Task kiểm đủ file và công bố thư mục kết quả theo run dưới `AQ_DASHBOARD_EXPORT_ROOT`. Đường dẫn hiển thị trong task log. |

Timeout đặt theo từng bước và nên được rà lại sau khi đo trên máy tích hợp. Các bước ghi dữ liệu mặc định không tự retry. Khi kiểm thử retry có kiểm soát, có thể tạm dừng Flume trên môi trường demo trước lúc task xác minh log bắt đầu rồi bật lại trong khoảng retry. Sau đó kiểm tra Airflow chuyển trạng thái và log HDFS đủ cho đúng run. Lưu Graph/Grid, log, ảnh và kết quả đối chiếu trong `10_Evidence/TV5`.
