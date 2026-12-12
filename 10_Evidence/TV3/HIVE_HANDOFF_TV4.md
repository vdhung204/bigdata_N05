# Bàn giao TV3 → TV4: mẫu PM2.5 năm 2020

## Đầu ra HDFS đã xuất bản

| Mục | Path |
| --- | --- |
| Curated | `/air_quality/curated/measurements/year=2020/parameter_code=88101/` |
| Reject | `/air_quality/reject/hourly/year=2020/parameter_code=88101/` |
| Quality 9 cột | `/air_quality/output/pig/quality_summary/quality_2020_88101_tv3_20261211T181419Z_36053_hive_csv_v1.csv` |
| Log Flume | `/air_quality/logs/flume/processing_log_tv3_flume_20261212T041527Z_373.1797048931822` |

`run_id` Pig: `tv3_20261211T181419Z_36053`. Curated/reject/quality được xuất lại từ annotated đã kiểm định vào run riêng `hive_csv_v1`; output gốc 24 cột vẫn được giữ để audit. Log Flume cuối có `job_id=tv3_20261211T181419Z_36053_hive_csv_v1_final_success`. File HDFS đã được tải về và so khớp byte với log nguồn.

## Schema và cách đọc

- Curated là CSV UTF-8 có quote khi cần và header trong mỗi part file. 23 cột vật lý theo đúng thứ tự `stg_curated_hourly` trên nhánh TV4: `state_code,county_code,site_num,poc,latitude,longitude,datum,parameter_name,date_local,time_local,date_gmt,time_gmt,sample_measurement,units_of_measure,mdl,uncertainty,qualifier,method_type,method_code,method_name,state_name,county_name,date_of_last_change`. Hive lấy `year` và `parameter_code` từ partition path, tạo 25 cột staging và 24 trường dữ liệu logic cùng năm phân tích.
- Mã định danh là STRING, gồm cả số 0 đầu. Ngày là chuỗi ISO `YYYY-MM-DD` để TV4 cast DATE; số được Pig cast DOUBLE trước khi xuất. Blank nullable giữ blank/NULL, không đổi đơn vị hoặc xóa qualifier.
- Reject giữ 24 cột raw, `extra_column`, `source_file`, `source_year`, `source_parameter_code`, `reject_reason`: tổng 29 cột. Mẫu lớn có 0 reject; fixture độc lập có 5 input, 2 curated, 3 reject.
- Quality là CSV 9 cột đúng thứ tự `stg_pig_quality_summary`: `file_name,year,parameter_code,input_rows,valid_rows,reject_rows,duplicate_candidates,missing_by_column,qualifier_counts`. Hai map cuối mã hóa thành `tên=đếm;tên=đếm`, percent-encode tên theo UTF-8. Ví dụ `(EMPTY)` thành `%28EMPTY%29`; có thể giải mã bằng URL percent-decoding. Bốn báo cáo chi tiết vẫn ở thư mục evidence.
- Log Flume chính thức nằm trực tiếp trong `/air_quality/logs/flume/`, phù hợp `stg_flume_logs` của TV4. Các log smoke cũ nằm trong thư mục con; DDL Hive ở root không cần đọc chúng.

## Số liệu và kiểm tra TV3 đã chạy

`input_rows=7.528.605`, `curated=7.528.605`, `reject=0`, `duplicate_candidates=0`; tổng các nhóm qualifier bằng 7.528.605. Đã đọc lại mọi dòng curated/reject bằng CSV parser, xác nhận 23/29 cột và `input=curated+reject`. HDFS fsck trên curated chính thức `HEALTHY`. Xem `runs/tv3_20261211T181419Z_36053/hive_csv_v1/row_count_reconciliation.txt`, `published_paths.txt`, `published_curated_fsck.txt` và `hive_quality_summary.csv`.

## TV4 cần chạy và gửi lại kết quả

Sau khi tạo bảng bằng DDL trên nhánh TV4:

```sql
MSCK REPAIR TABLE air_quality.stg_curated_hourly;
SHOW PARTITIONS air_quality.stg_curated_hourly;
SELECT COUNT(*) FROM air_quality.stg_curated_hourly
WHERE year=2020 AND parameter_code='88101';
SELECT state_code, county_code, site_num, poc, parameter_code,
       date_local, sample_measurement, units_of_measure
FROM air_quality.stg_curated_hourly
WHERE year=2020 AND parameter_code='88101' LIMIT 10;
SELECT file_name, input_rows, valid_rows, reject_rows, duplicate_candidates
FROM air_quality.stg_pig_quality_summary;
```

Mốc đối chiếu `COUNT(*)` là **7.528.605**. Kiểm tra thêm một vài bản ghi có dấu phẩy/quote trong text, mã có số 0 đầu, ngày và số sau cast vào `fact_hourly_measurement`, và log có đúng `run_id`/`job_id`. Máy TV3 chưa cài Hive nên chưa có kết quả truy vấn Hive thật. Phạm vi hiện chỉ là một file Hourly PM2.5 năm 2020, chưa đại diện cho 36 file.
