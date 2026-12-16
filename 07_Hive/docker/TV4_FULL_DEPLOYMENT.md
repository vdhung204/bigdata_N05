> **Cập nhật 16/12/2026:** Run 20261215T162455Z đã thực hiện và có evidence. Phạm vi là 18 partition 2023–2025; không phải 36 partition. Đây là runbook để truy vết/tái triển khai có kiểm soát, không cần chạy lại để TV5 đọc export. Khi cần chạy lại, dùng main mới nhất và chỉ thực hiện sau khi TV4 kiểm tra target/backup.
>
# TV4 deployment: TV3 three-year HDFS -> Hive Docker -> TV5 Parquet

## Phạm vi

Phạm vi Hourly chính thức cho lần nghiệm thu này là **2023–2025 × sáu EPA parameter codes** (`44201`, `42401`, `42101`, `42602`, `88101`, `81102`), tổng cộng **18 partition**.

HDFS CURATED hiện còn phạm vi 2023–2025. Docker CURATED phải khớp chính xác phạm vi này; nếu còn file cũ 2020–2022 hoặc thiếu file, runner sẽ dừng, không tự xóa hay ghi đè dữ liệu. Không chạy lại 35 job Pig của TV3 và không nạp lại ba CSV JDBC.

Daily AQI JDBC là nguồn độc lập đã có trong Hive. Runner tiếp tục kiểm tra đối chiếu 14.326 AQI events; không thay đổi phạm vi nguồn Daily AQI trong lần thu gọn Hourly này.

## Runner thực hiện

1. Đọc danh sách partition CURATED từ HDFS local và yêu cầu đúng 18 cặp năm/mã.
2. Đọc manifest TV3 cũ trong Docker volume; nếu manifest chỉ còn trong host evidence từ lần chạy trước, dùng bản đó. Đối chiếu từng file CURATED theo source path, kích thước và SHA-256.
3. Xác minh trực tiếp 229 file CURATED hiện có trong Docker volume. Nếu file thiếu, thừa hoặc checksum sai, runner dừng; không truyền lại và không ghi đè CURATED.
4. Chọn đúng 18 quality summary theo nội dung CSV; kiểm tra schema, tính duy nhất và `input_rows = valid_rows + reject_rows`.
5. Chọn đúng 18 Flume log theo `run_id`/ `file_name`, yêu cầu mỗi cặp năm/mã có đúng một log.
6. Chỉ truyền quality, Flume và reject (nếu có) vào staging tạm. Xác minh kích thước và SHA-256 trước khi thay các thư mục quality/Flume/reject đang dùng. CURATED được giữ nguyên.
7. Chạy Hive full pipeline, tái sử dụng các bảng JDBC hiện có.
8. Loại metadata partition 2020–2022 khỏi bảng staging/fact; repair staging và nạp đúng 18 partition Hourly 2023–2025.
9. Chạy assertion cho quality, staging, fact và sáu Dashboard exports; đồng thời giữ kiểm tra độc lập Daily AQI.
10. Xuất sáu bộ Parquet, tạo checksum/count evidence và tạo handoff note cho TV5. Parquet payload không được commit lên GitHub.

## Chạy

Chạy từ WSL Ubuntu trên máy TV2, tại repository root và đúng branch:

```bash
cd /home/duong/bigdata_N05_tv2_full_review
git pull --ff-only
bash 07_Hive/docker/run_tv4_pipeline_and_push.sh
```

Branch hiện hành: `main`. Không checkout nhánh feature cũ chỉ để chạy lại evidence đã có.

Không chạy `git reset --hard`, `git clean`, `docker compose down -v`, và không xóa named volumes.

## Output

- Host run log: `10_Evidence/TV4/host_runs/`
- Reuse/stage manifest và quality reconciliation: `10_Evidence/TV4/tv3_three_year_stage_<run_id>/`
- Hive logs và assertions: `10_Evidence/TV4/tv3_full_<timestamp>/`
- Parquet counts/checksum: `10_Evidence/TV4/full_export_<run_id>/`
- TV5 handoff note: `11_Results/tv4_full_handoff/<run_id>/README.md`
- Sáu Parquet directories: `11_Results/TV4_DASHBOARD_EXPORT_FULL_<run_id>/`

Sáu thư mục Parquet bắt buộc: `dashboard_kpi`, `dashboard_station_map`, `dashboard_trend`, `dashboard_aqi_events`, `dashboard_data_quality`, `dashboard_pipeline_status`.

## An toàn dữ liệu

- Không có bước nào truyền lại 18 GB CURATED nếu checksum hiện tại khớp manifest cũ.
- Nếu manifest cũ không có đủ SHA-256, file CURATED không khớp hoặc HDFS scope không đủ 18 partition, runner dừng trước khi thay dữ liệu live.
- Quality/Flume/reject cũ được backup tại `/air_quality/_handoff_backups/<run_id>/`.
- Không xóa named volume `hive_air_quality`, `hive_warehouse`, `hive_metastore`.
- Hive đọc `file:/air_quality/...` trong Docker volume; đây không phải truy vấn trực tiếp NameNode HDFS từ container.
- Chia sẻ thư mục Parquet export với TV5 qua kênh lưu trữ nội bộ; không commit payload lên GitHub.
