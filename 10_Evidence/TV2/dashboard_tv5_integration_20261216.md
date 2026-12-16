# TV2 — Dashboard TV5 integration trên export TV4 (16/12/2026)

## Phân công và môi trường

TV2 là người trực tiếp triển khai/chạy tích hợp Dashboard TV5 trên máy SUN. TV5 sở hữu mã nguồn Dashboard và phối hợp sửa lỗi. Bài kiểm thử chạy trong Ubuntu 24.04/WSL2 trên SUN, virtual environment riêng của Dashboard (`.venv-linux`), với mã nguồn nhánh `fix/dashboard-ui-20261216`; nhánh này đã được hợp nhất vào `main` qua PR #10.

## Nguồn dữ liệu

Export TV4 được đọc trực tiếp từ workspace TV2, không copy hoặc sửa dữ liệu:

`/home/duong/bigdata_N05_tv2_full_review/11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z`

Kiểm tra tại thời điểm chạy:
- Thư mục tồn tại.
- `du -sh`: 3.6M.
- `find "$TV4_EXPORT" -mindepth 2 -maxdepth 2 -type f | wc -l`: 28. Đây là số tệp ở độ sâu được chỉ định, không phải số Parquet part files.
- Export counts TV4 riêng ghi 14 Parquet part files thuộc sáu view cốt lõi.

## Lệnh đã chạy

Từ thư mục `09_Dashboard` của workspace `~/bigdata_N05_tv5_integrated`:

~~~bash
export AQ_DASHBOARD_DATA_DIR="$HOME/bigdata_N05_tv2_full_review/11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z"
export AQ_DASHBOARD_FULL_EXPORT_DIR="$AQ_DASHBOARD_DATA_DIR"
"$PY" -m unittest discover -s tests -v
~~~

## Kết quả

**Ran 11 tests in 14.552s — OK**

| Test | Kết quả |
|---|---|
| test_airflow_latest_run_and_task_states | PASS |
| test_airflow_url_allows_http_only_for_loopback | PASS |
| test_airflow_url_requires_https_for_remote_hosts | PASS |
| test_all_six_pages_with_temporary_exports | PASS |
| test_county_filter_on_parquet_and_event_export | PASS |
| test_entrypoint_runs_without_export | PASS |
| test_epa_parameter_and_internal_aqi_labels_are_complete | PASS |
| test_hive_aqi_daily_includes_days_below_event_threshold | PASS |
| test_hive_detail_reads_selected_partition | PASS |
| test_tv4_export_on_all_six_pages | PASS |
| test_tv4_full_export_18_partitions_on_all_six_pages | PASS |

Các cảnh báo `No runtime found` và `missing ScriptRunContext` xuất hiện do Streamlit được gọi trong chế độ unittest/bare mode; tất cả test đều kết thúc `ok`.

## Phạm vi dữ liệu được kiểm tra

- 18 partition, 2023–2025 × sáu mã EPA.
- 18 quality rows.
- 89.363.969 input rows và 89.363.969 valid rows.
- 0 reject rows và 0 duplicate candidates.
- 14.326 AQI events.
- Sáu view Parquet cốt lõi; 14 part files theo export counts TV4.

## Liên kết mã nguồn

- PR #10: https://github.com/vdhung204/bigdata_N05/pull/10
- Main commit: https://github.com/vdhung204/bigdata_N05/commit/aefa03c5efc289f3a9f3c78d42f42159bec9124a
- TV4 export counts: ../TV4/full_export_20261215T162455Z/export_counts.tsv

## Giới hạn chưa nghiệm thu

- Kết quả này chứng minh Dashboard đọc được export TV4 trên SUN và các luồng kiểm thử sáu trang đạt; chưa phải ảnh chụp trực quan sau sửa UI.
- Cần chạy lại Streamlit từ `main`, chụp sáu trang, kiểm tra bộ lọc và tải CSV để hoàn tất nghiệm thu giao diện thủ công.
- Airflow live end-to-end và retry Flume agent thật chưa được thực hiện.
- Publisher local-source copy/checksum trên SUN chưa được ghi nhận trong lượt test Dashboard này.
- Hai view mở rộng `dashboard_trend_detail` và `dashboard_aqi_daily` không có trong handoff sáu view hiện hành.
