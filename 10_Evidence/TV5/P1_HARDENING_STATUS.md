# TV5 P1 hardening — trạng thái triển khai

**Nhánh:** feature/tv5-p1-hardening  
**Nhánh gốc:** feature/tv5-airflow-dashboard  
**Phạm vi:** sửa mã nguồn và bổ sung kiểm thử; không thực hiện merge vào main.

## 1. Đã sửa trong mã nguồn

| Hạng mục | Thay đổi | Cách kiểm tra |
|---|---|---|
| Preflight dịch vụ | Thêm task preflight sau validate_input, trước các task ghi dữ liệu. Chạy version probe Java/Javac/Pig; kiểm tra Hadoop CLI/HDFS, Beeline/HiveServer2, MySQL reader và số dòng ba bảng, Connector/J, Flume agent và spool. | Có bộ kiểm thử mock tại 08_Airflow/tests/test_preflight.py. |
| PM10 trong sample_pm | verify_outputs.sh nhận sample_pm, kiểm tra tệp PM2.5 và PM10. Kích thước CSV PM10 được đọc từ ZIP nguồn đã tải và so sánh với HDFS. run_step.sh truyền đúng scope. | Đã thêm test_verify_outputs.py để mô phỏng HDFS bằng stub: trường hợp kích thước khớp qua, trường hợp lệch bị từ chối. Đã chạy mô phỏng tương đương và kiểm tra cú pháp Bash. |
| Token Airflow | Dashboard chỉ chấp nhận HTTP với loopback; Airflow ở hostname từ xa phải dùng HTTPS. URL có user/password, query hoặc fragment vẫn bị từ chối. | Có kiểm thử URL trong 09_Dashboard/tests/test_dashboard.py; đã kiểm tra các trường hợp HTTPS, HTTP remote và loopback. |
| Tài liệu | Cập nhật DAG lên 10 task, mô tả preflight, phạm vi sample/sample_pm và giới hạn full. | Đối chiếu README, Chương 7 và tài liệu minh chứng. |

GitHub Actions đã chạy thành công: [run #12](https://github.com/vdhung204/bigdata_N05/actions/runs/49425864683). Kết quả gồm 9 kiểm thử Airflow preflight/URL, 2 kiểm thử xác minh PM10, py_compile, bash -n và git diff --check đều PASS. Đây là kiểm thử tự động với mock/stub cho dịch vụ; không thay thế nghiệm thu HDFS, MySQL, HiveServer2, Pig và Flume thật.

## 2. Các điều kiện chưa thể nghiệm thu từ repository

1. **Chưa chạy end-to-end với dịch vụ thật.** Máy phát triển đã được ghi nhận trước đây không có đủ Java/Hadoop, MySQL, Flume, Pig và Beeline trên PATH/cổng dịch vụ. Không được đánh dấu các task tích hợp là PASS khi chưa chạy trên máy tích hợp.
2. **Chưa thử retry bằng Flume thật.** Các ca trước dùng JSONL mô phỏng. Cần tạm dừng/khởi động lại agent có kiểm soát và lưu Graph/Grid cùng log HDFS.
3. **Chưa hỗ trợ full end-to-end.** DAG chỉ nhận sample và sample_pm. full ở bước manifest/raw TV2 không chứng minh TV3/Hive đã xử lý đủ 36 tệp. Không mở rộng phạm vi này khi chưa có quy ước phân vùng và tiêu chí nghiệm thu thống nhất với TV3/TV4.
4. **Chưa xác nhận kết nối bảo mật Airflow thực tế.** Code buộc HTTPS cho hostname từ xa, nhưng chứng thư TLS, reverse proxy và quyền token phải được cấu hình/kiểm tra trên máy triển khai.

## 3. Điều kiện preflight

Trên worker Airflow, cần chuẩn bị:

- java, javac, hdfs, pig, beeline, mysql, mysqladmin, flume-ng và pgrep (trừ khi dùng PID file).
- HDFS đang chạy và có thể đọc root.
- MySQL reader tv2_jdbc_reader kết nối được và ba bảng có lần lượt 20.994, 370.090 và 1.955.380 dòng.
- MySQL Connector/J tại AQ_JDBC_JAR hoặc đường dẫn mặc định.
- Mật khẩu reader ở $HOME/.config/air_quality/jdbc_password hoặc biến AQ_JDBC_PASSWORD.
- HiveServer2 trả lời truy vấn SELECT 1 qua HIVE_BEELINE_URL.
- Flume agent đang chạy trên worker và dùng cùng AQ_LOG_SPOOL. Mặc định kiểm tra tiến trình org.apache.flume.node.Application; nếu dùng PID file, AQ_FLUME_AGENT_PID_FILE phải trỏ tới PID của JVM Flume.

## 4. Lệnh kiểm tra trên máy tích hợp

Chạy từ gốc repository sau khi đã source cấu hình môi trường:

~~~bash
source "$HOME/n05_pipeline.env"
export AQ_PIPELINE_ENV="$HOME/n05_pipeline.env"

python -m unittest discover -s 02_Hadoop/tests -v
python -m unittest discover -s 08_Airflow/tests -v
python -m unittest discover -s 09_Dashboard/tests -v

# Kiểm tra manifest, không khởi chạy pipeline:
AQ_SCOPE=sample_pm bash 08_Airflow/scripts/run_step.sh validate_input

# Preflight chỉ thực hiện sau khi các dịch vụ trên thực sự đã được bật:
AQ_SCOPE=sample_pm AQ_RUN_ID=preflight_manual_001 \
  bash 08_Airflow/scripts/run_step.sh preflight
~~~

Sau khi preflight đạt, mới trigger DAG sample hoặc sample_pm. Không dùng lại phân vùng curated/reject đã tồn tại; script TV3 chủ động từ chối ghi đè.

## 5. Kết luận trạng thái

**Đã cập nhật mã nguồn và tài liệu trên nhánh riêng. Chưa nghiệm thu tích hợp thật và chưa merge.** Các bằng chứng mới chỉ được bổ sung sau khi nhóm chạy lệnh trên máy tích hợp, lưu log thật và xác nhận số liệu theo đúng AQ_RUN_ID.
