# TV2 — Evidence

TV2 là đầu mối tích hợp/vận hành trên máy SUN. Ngoài evidence HDFS/MySQL/JDBC của TV2, thư mục này cần lưu các minh chứng do TV2 thu thập trong các lượt tích hợp thành phần TV3 (Flume/Pig), TV4 (Hive) và giai đoạn tiếp theo TV5 (Airflow/Dashboard). Phải ghi rõ run ID, host, thời điểm, lệnh/script, phạm vi dữ liệu, exit code, số dòng, checksum và đường dẫn output. Việc TV2 thực thi tích hợp không thay đổi quyền tác giả mã nguồn/logic của TV3, TV4 hoặc TV5.

Copy actual logs from original TV2 machine using `prepare_git.sh`; do not create fake logs. Hourly deep audit was stopped after a sample, so `hourly_content_audit.log` may include a partial next file; only completed checkpoint entries count. Never commit passwords, private keys, database dump, full data, WSL VHDX, or local runtime state. Verify before commit.
