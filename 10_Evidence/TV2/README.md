# TV2 — Evidence

TV2 là đầu mối tích hợp/vận hành trên máy SUN. Ngoài evidence HDFS/MySQL/JDBC của TV2, thư mục này cần lưu các minh chứng do TV2 thu thập trong các lượt tích hợp thành phần TV3 (Flume/Pig), TV4 (Hive) và giai đoạn tiếp theo TV5 (Airflow/Dashboard). Phải ghi rõ run ID, host, thời điểm, lệnh/script, phạm vi dữ liệu, exit code, số dòng, checksum và đường dẫn output. Việc TV2 thực thi tích hợp không thay đổi quyền tác giả mã nguồn/logic của TV3, TV4 hoặc TV5.

Copy actual logs from original TV2 machine using `prepare_git.sh`; do not create fake logs. Hourly deep audit was stopped after a sample, so `hourly_content_audit.log` may include a partial next file; only completed checkpoint entries count. Never commit passwords, private keys, database dump, full data, WSL VHDX, or local runtime state. Verify before commit.


## TV2 tích hợp Dashboard TV5 trên export TV4 — 16/12/2026

TV2 trực tiếp chạy bộ kiểm thử Dashboard trên máy SUN bằng virtual environment `.venv-linux`, mã nguồn nhánh `fix/dashboard-ui-20261216` (đã merge main qua PR #10), và export TV4 đặt tại workspace TV2:

`/home/duong/bigdata_N05_tv2_full_review/11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z`

- Lệnh: `python -m unittest discover -s tests -v` trong `09_Dashboard`.
- Biến dữ liệu: `AQ_DASHBOARD_DATA_DIR` và `AQ_DASHBOARD_FULL_EXPORT_DIR` cùng trỏ tới export TV4.
- Kiểm tra thư mục: tồn tại; `du -sh` trả 3.6M; `find -mindepth 2 -maxdepth 2 -type f | wc -l` trả 28.
- Kết quả: `Ran 11 tests in 14.552s — OK`.
- Test full export: `test_tv4_full_export_18_partitions_on_all_six_pages` PASS.
- Cảnh báo Streamlit `No runtime found` / `missing ScriptRunContext` xuất hiện do chạy trong chế độ unittest/bare mode; không làm test fail.

Đây là minh chứng TV2 tích hợp/chạy ứng dụng TV5 trên dữ liệu TV4. Không phải bằng chứng Airflow đã chạy live E2E hoặc Flume retry thật. Ảnh chụp UI sau PR #10 và CSV tải thủ công còn cần bổ sung.


- [Dashboard TV5 trên export 18 partition — 16/12/2026](dashboard_tv5_integration_20261216.md)
