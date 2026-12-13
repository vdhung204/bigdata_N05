# TV5 — Kiểm tra môi trường phát triển 09/12/2026

Các kết quả dưới đây ghi nhận kiểm tra trên nhánh `feature/tv5-airflow-dashboard`, trong Windows và Ubuntu WSL2. Tệp đầu vào tạm của các bài kiểm thử chỉ phục vụ kiểm tra mã.

| Kiểm tra | Kết quả |
|---|---|
| Airflow 3.4.0, Python 3.11.18, standard provider 1.21.0 trên WSL2 | `airflow dags list --local` nạp DAG `epa_air_quality_pipeline`. `airflow dags list-import-errors --local -o json` trả `[]`. Kiểm tra mã DAG xác nhận 9 task và 8 dependency theo thứ tự. |
| `airflow tasks test epa_air_quality_pipeline validate_input 2026-12-09T00:00:00Z` | Task thực thi BashOperator, in `Manifest: 9 verified entries for sample`, mã thoát `0`, trạng thái `success`. |
| `AQ_SCOPE=full bash 08_Airflow/scripts/run_step.sh validate_input` | In `Manifest: 44 verified entries for full`. Đây là kiểm tra manifest; mức xác minh ZIP/HDFS nằm ở ingestion. |
| Kiểm tra bộ đọc log bằng JSONL tạm | Từ chối log của run cũ và chấp nhận đủ 10 job thành công của run được kiểm tra trong phạm vi mẫu. |
| Kiểm tra công bố export với adapter tạm | Từ chối bộ thiếu tệp, công bố bộ đủ 6 tệp và dùng lại thư mục khi gọi lại cùng run. |
| Streamlit 1.68.0 trên Python 3.11 Windows và WSL2 | Ba kiểm thử tự động đạt trên cả hai môi trường. Đã kiểm tra sáu trang với dữ liệu tạm, CSV/Parquet, mã có số 0 đầu, lọc theo hạt và nút tải Xu hướng/AQI. |
| Preview Dashboard cục bộ trên Windows | Streamlit khởi động tại `127.0.0.1:8501`; endpoint sức khỏe trả `ok`. |

## Bổ sung sau tích hợp

- Log và Graph/Grid của DAG chạy với HDFS, JDBC, Flume, Pig và Hive.
- Ca lỗi có kiểm soát và lần retry thành công trên máy demo.
- Sáu ảnh Dashboard từ export thật, truy vấn đối chiếu và CSV tải xuống.
- Thời gian xử lý và kết quả kiểm chứng theo phạm vi sample/full.
