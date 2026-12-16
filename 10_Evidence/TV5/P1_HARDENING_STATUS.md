# TV5 P1 hardening — trạng thái cập nhật 16/12/2026

**Trạng thái mã nguồn:** các thay đổi P1 đã được tích hợp vào main. Nội dung nhánh feature/tv5-p1-hardening trong lịch sử chỉ còn giá trị truy vết; không ghi "chưa merge" như trạng thái hiện tại.

## 1. Các thay đổi đã tích hợp

| Hạng mục | Thay đổi | Bằng chứng |
|---|---|---|
| Preflight | Task preflight sau validate_input, trước task ghi dữ liệu; kiểm tra executable, Java/Javac/Pig, Hadoop CLI/HDFS, Beeline/HiveServer2, MySQL reader/count, Connector/J, Flume agent và spool | 08_Airflow/tests/test_preflight.py |
| PM10 trong sample_pm | verify_outputs.sh nhận sample_pm, kiểm tra cả PM2.5 và PM10; kích thước PM10 lấy từ ZIP nguồn đã tải | test_verify_outputs.py dùng HDFS stub |
| Token Airflow | Chỉ chấp nhận HTTP cho loopback; Airflow từ xa phải dùng HTTPS; từ chối URL có user/password, query hoặc fragment | 09_Dashboard/tests/test_dashboard.py |
| Tài liệu | DAG được mô tả là 10 task, preflight và scope sample/sample_pm | README và Chương 7 |

GitHub Actions run #12: [workflow run](https://github.com/vdhung204/bigdata_N05/actions/runs/49425864683). Bộ kiểm tra gồm 9 kiểm thử Airflow preflight/URL, 2 kiểm thử xác minh PM10, py_compile, bash -n và git diff --check. Đây là kiểm thử mã nguồn/mock/stub, không thay thế nghiệm thu dịch vụ thật.

## 2. Phạm vi DAG hiện tại

DAG epa_air_quality_pipeline có 10 task và chỉ nhận scope sample hoặc sample_pm. Scope full không phải full end-to-end: phần full trong TV2 chỉ kiểm tra manifest/raw; không chứng minh TV3/Hive/Dashboard đã xử lý đủ 36 tệp.

Đợt TV4 đã nghiệm thu độc lập 18 partition 2023–2025. Kết quả TV4 này không làm DAG Airflow tự động hỗ trợ 18 partition. Không chạy full qua DAG ở phiên bản hiện tại.

## 3. Điều kiện tích hợp thật còn chờ

1. Chạy trên worker tích hợp có Java, Hadoop/HDFS, MySQL reader, Connector/J, Pig, Flume agent/spool, Beeline và HiveServer2 thật.
2. Preflight phải đạt trước khi trigger DAG.
3. Chạy một lượt sample hoặc sample_pm bằng dịch vụ thật; lưu DAG run ID, Graph/Grid và task logs.
4. Kiểm tra mọi log đúng AQ_RUN_ID; không dùng log cũ hoặc JSONL mô phỏng để chứng minh run mới.
5. Thử retry bằng Flume agent thật, không chỉ JSONL mock.
6. Xác minh Dashboard đọc được export 18 partition của TV4.
7. Xử lý khác biệt publisher: mã hiện yêu cầu tám export, trong khi lần bàn giao TV4 ngày 15/12 có sáu view cốt lõi. Chọn một trong hai cách: sáu bắt buộc + hai optional, hoặc tạo đủ hai view mở rộng.
8. Xác định cơ chế chuyển Parquet từ Docker host/volume tới Airflow worker. TV4 hiện chưa publish Parquet lên HDFS trực tiếp.

## 4. Preflight cần có trên worker

- java, javac, hdfs, pig, beeline, mysql, mysqladmin, flume-ng và pgrep (trừ khi dùng PID file).
- HDFS đang chạy và đọc được root.
- MySQL reader tv2_jdbc_reader kết nối được; ba bảng có 20.994, 370.090 và 1.955.380 dòng.
- Connector/J tại AQ_JDBC_JAR hoặc đường dẫn đã cấu hình.
- Mật khẩu reader trong file cấu hình riêng quyền hạn phù hợp hoặc biến môi trường; không commit secret.
- HiveServer2 trả lời SELECT 1 qua HIVE_BEELINE_URL.
- Flume agent đang chạy trên worker, dùng cùng AQ_LOG_SPOOL.

## 5. Lệnh kiểm tra

Chạy từ gốc repo sau khi cấu hình môi trường:

~~~bash
source "$HOME/n05_pipeline.env"
export AQ_PIPELINE_ENV="$HOME/n05_pipeline.env"

python -m unittest discover -s 02_Hadoop/tests -v
python -m unittest discover -s 08_Airflow/tests -v
python -m unittest discover -s 09_Dashboard/tests -v

# Chỉ kiểm tra manifest, không khởi chạy pipeline:
AQ_SCOPE=sample_pm bash 08_Airflow/scripts/run_step.sh validate_input

# Chỉ chạy preflight khi các dịch vụ thật đã được bật:
AQ_SCOPE=sample_pm AQ_RUN_ID=preflight_manual_001 \
  bash 08_Airflow/scripts/run_step.sh preflight
~~~

Không dùng lại phân vùng curated/reject đã tồn tại; script TV3 chủ động từ chối ghi đè.

## 6. Kết luận

**P1 hardening đã có trong main; TV5 chưa được nghiệm thu live end-to-end.** Chỉ cập nhật trạng thái tích hợp sau khi có log thật theo đúng run ID, evidence Dashboard trên export 18 partition và ca retry Flume thật.
