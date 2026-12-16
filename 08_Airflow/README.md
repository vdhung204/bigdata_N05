# Airflow — kiểm định handoff EPA AQS hiện có

## DAG chính

Giữ dag_id epa_air_quality_pipeline, chuyển DAG thành bộ điều phối kiểm định chỉ đọc cho dữ liệu TV4 đã hoàn thành:

- 18 partition: 2023–2025 × sáu mã EPA 42101, 42401, 42602, 44201, 81102, 88101.
- 89.363.969 dòng input/valid; 0 reject; 0 duplicate candidates.
- 229 curated part files, 18 quality CSV, 18 Flume JSONL logs.
- Sáu bộ Parquet Dashboard: KPI, station map, trend, AQI events, data quality, pipeline status.

DAG chạy thủ công (schedule=None), gồm năm task:

1. validate_hdfs_curated_quality_18: kiểm tra 18 thư mục curated, 229 part files/byte size theo TV4 stage manifest, 18 quality CSV và reject.
2. validate_hive_partitions_quality_18: kiểm tra đủ 18 partition staging/fact, quality summary 18 dòng, tổng input/valid/reject/duplicate và KPI. Không quét lại 89 triệu fact rows.
3. validate_dashboard_parquet_6: kiểm tra sáu view bằng PyArrow, đối chiếu số file theo manifest, cấu trúc cột, số dòng Hive, khóa trạm và nhóm trạng thái pipeline; ghi nhận chênh lệch byte thay vì dùng byte size làm điều kiện duy nhất.
4. validate_flume_jsonl_18: đọc 18 log JSONL đã tồn tại và xác minh event Pig SUCCESS theo run/file. Không khởi động Flume agent.
5. publish_validation_evidence: tạo summary JSON/Markdown theo Airflow run ID khi bốn kiểm định đều SUCCESS.

Đây không phải pipeline RAW-to-CURATED chạy lại từ đầu. DagRun chứng minh Airflow đã điều phối kiểm định các artefact đã xử lý; không ghi rằng lượt chạy này đã thực hiện ingestion, JDBC, Pig hoặc Hive transformation.

## Ranh giới an toàn

DAG không gọi run_step.sh và không thực thi RAW ingestion/HDFS upload, JDBC import, Flume agent start, Pig cleaning, Hive DDL/INSERT/LOAD/export hoặc Dashboard export/copy/overwrite.

HDFS chỉ dùng test/count/ls/cat; Hive chỉ SHOW PARTITIONS và SELECT; Parquet chỉ được đọc. Dữ liệu chỉ ghi vào 10_Evidence/TV5/airflow_validation/<run_id>/.

Hive TV4 dùng Docker named volume URI file:/air_quality; không tuyên bố Hive đọc trực tiếp WSL HDFS.

## Cấu hình SUN/WSL2

    cd ~/bigdata_N05_tv5_integrated
    source "$HOME/.venvs/n05-airflow/bin/activate"
    source "$HOME/n05_pipeline.env"
    export AIRFLOW_HOME="$HOME/.local/state/n05-airflow"
    export AIRFLOW__CORE__DAGS_FOLDER="$PWD/08_Airflow/dags"
    airflow dags list-import-errors --local
    airflow dags list --local

n05_pipeline.env cần HADOOP_HOME, HADOOP_CONF_DIR, JAVA_HOME, HIVE_BEELINE_URL. Không đưa token/password vào Git.

Dashboard export mặc định:
$HOME/bigdata_N05_tv2_full_review/11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z

Dashboard Python mặc định:
$HOME/bigdata_N05_tv2_full_review/09_Dashboard/.venv-linux/bin/python

Có thể override AQ_TV4_DASHBOARD_EXPORT_DIR và AQ_DASHBOARD_PYTHON.

## Thay DAG cục bộ cũ

DAG tv4_existing_data_validation được tạo cục bộ để kiểm tra handoff. Chuyển nó ra khỏi Airflow DAG folder để Airflow không nạp DAG thứ hai; giữ lại file:

    cd ~/bigdata_N05_tv5_integrated
    mkdir -p 08_Airflow/archive
    if [ -f 08_Airflow/dags/tv4_existing_data_validation.py ]; then
      mv 08_Airflow/dags/tv4_existing_data_validation.py \
         "08_Airflow/archive/tv4_existing_data_validation.py.$(date -u +%Y%m%dT%H%M%SZ).disabled"
    fi

Không xóa airflow.db, DAG run cũ hoặc 10_Evidence/TV5/airflow_validation/. Giữ script validate_existing_tv4.py cũ để truy vết; DAG mới dùng validate_existing_tv4_handoff.py.

## Kiểm tra và kích hoạt

    python3 -m py_compile 08_Airflow/dags/epa_air_quality_pipeline.py 08_Airflow/scripts/validate_existing_tv4_handoff.py
    python -m unittest 08_Airflow/tests/test_validate_existing_tv4_handoff.py -v
    airflow dags list-import-errors --local
    airflow dags list --local | grep epa_air_quality_pipeline

Sau khi DAG parse sạch và HDFS/Hive/Dashboard export sẵn sàng:

    airflow dags unpause epa_air_quality_pipeline

Trigger thủ công epa_air_quality_pipeline trên Airflow UI. DAG mới không còn scope=sample/sample_pm; không trigger DAG cũ.

## Evidence

Mỗi run tạo hdfs.json, hive.json, dashboard.json, flume.json, summary.json, summary.md tại:
10_Evidence/TV5/airflow_validation/<safe_airflow_run_id>/

DagRun chỉ SUCCESS khi bốn kiểm định độc lập và task publish summary đều thành công. Unit test không thay live acceptance; chỉ xác nhận hoàn tất sau một DagRun thực tế SUCCESS cùng task states và summary evidence.
