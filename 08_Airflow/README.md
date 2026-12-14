# Điều phối EPA AQS bằng Airflow

DAG `epa_air_quality_pipeline` chạy thủ công với `sample` (PM2.5 năm 2020) hoặc `sample_pm` (PM2.5 và PM10 năm 2020). Cả hai dùng 8 tệp bổ trợ. Kiểm tra manifest riêng vẫn hỗ trợ `full`. Mỗi lần chỉ có một DAG run hoạt động trên cùng Airflow. [Hợp đồng dữ liệu](../00_Docs/DATA_CONTRACT.md)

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

Chuẩn bị Java/Hadoop và MySQL/JDBC theo [README của TV2](../README_storage.md). Chuẩn bị Pig và Flume theo [hướng dẫn TV3](../README_processing.md). Khởi động Flume agent riêng, dùng chung spool với worker, đặt sink tại `/air_quality/logs/flume` và prefix `processing_log`. Worker cũng cần Beeline và HiveServer2 đọc được cùng HDFS. Dùng môi trường tích hợp có phân vùng curated/reject của mẫu chưa tồn tại vì script TV3 từ chối ghi đè. Có thể chuẩn bị sẵn dữ liệu raw và JDBC bằng các script TV2 trên môi trường này.

```bash
cp -n 08_Airflow/pipeline.env.example "$HOME/n05_pipeline.env"
export AQ_PIPELINE_ENV="$HOME/n05_pipeline.env"
# Điền PATH, cấu hình JDBC, spool Flume và HIVE_BEELINE_URL cho máy tích hợp.
airflow standalone
```

Trong UI, bật DAG và chọn **Trigger DAG** với `{"scope": "sample"}` hoặc `{"scope": "sample_pm"}`. Với `sample_pm`, cần chuẩn bị cả hai phân vùng curated/reject 2020 chưa tồn tại. Hai lượt Pig dùng chung ID Airflow trong log và có thư mục đầu ra riêng theo mã thông số. Các script nhận `AQ_SCOPE` và `AQ_RUN_ID` qua môi trường.

| Task | Điều kiện chạy và đầu ra |
|---|---|
| `validate_input` | Kiểm tra manifest theo phạm vi đã chọn. |
| `upload_raw_hdfs` | Gọi `run_ingestion.sh` của TV2. Ingestion xác minh ZIP và kiểm tra HDFS. |
| `jdbc_import` | Gọi `run_jdbc_logged.sh` của TV2. MySQL đã nạp, JDBC reader đã thiết lập. |
| `pig_clean` | Gọi `run_tv3_sample.sh sample` và `publish_hive_handoff.sh` để tạo rồi công bố curated, reject và thống kê đã xác minh. Minh chứng Pig của lượt Airflow nằm dưới `TV3_EVIDENCE_ROOT`. |
| `verify_flume_logs` | Đọc JSONL đã đóng theo `AQ_FLUME_LOG_GLOB`. Chờ job HDFS cho từng ZIP, một job JDBC và một job Pig cho từng thông số của đúng `AQ_RUN_ID`. Task có 5 retry, cách nhau 1 phút. |
| `hive_load` | Gọi `run_jdbc_aqi.sh --skip-dashboard-export` để tạo schema Hive, nạp bảng JDBC và tính sự kiện AQI. |
| `hive_analysis` | Gọi `run_hive.sh --skip-jdbc` để nạp fact hourly, tổng hợp theo thời gian/địa lý, đọc chất lượng và log, rồi xuất các bảng Dashboard lên HDFS. |
| `validate_outputs` | Gọi `verify_outputs.sh` và kiểm tra hợp đồng mẫu trên Hive, gồm số mẫu, đơn vị, AQI, bản đồ và log của đúng lượt chạy. |
| `export_dashboard` | Tải 8 thư mục Parquet từ HDFS, gồm sáu export cơ bản và hai export chi tiết. Công bố cả bộ dưới `AQ_DASHBOARD_EXPORT_ROOT`. Dùng đường dẫn đã in trong log cho [Dashboard](../09_Dashboard/README.md). |

Timeout đặt theo từng bước và nên được rà lại sau khi đo trên máy tích hợp. Các bước ghi dữ liệu mặc định không tự retry. Khi kiểm thử retry có kiểm soát, có thể tạm dừng Flume trên môi trường demo trước lúc task xác minh log bắt đầu rồi bật lại trong khoảng retry. Sau đó kiểm tra Airflow chuyển trạng thái và log HDFS đủ cho đúng run. Lưu Graph/Grid, log, ảnh và kết quả đối chiếu trong `10_Evidence/TV5`.
