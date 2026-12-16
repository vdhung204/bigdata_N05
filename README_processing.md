> **Trạng thái TV3 cập nhật 16/12/2026:** TV3 chịu trách nhiệm phát triển script/logic Flume-Pig, fixture, schema và lượt chạy mẫu thành phần. TV2 tiếp nhận các thành phần này, tích hợp/cấu hình và trực tiếp chạy phạm vi mở rộng trên máy SUN. Kết quả tích hợp hiện tại gồm 18 partition (2023–2025 × sáu mã EPA), 229 curated part files, 18 quality CSV và 18 Flume logs; quality summary ghi 89.363.969 input = 89.363.969 valid, 0 reject, 0 duplicate candidates. Đây không phải toàn bộ 36 partition 2020–2025; 36 ZIP vẫn là dataset nguồn. Các ví dụ PM2.5 2020 phía dưới là run mẫu lịch sử, không thay thế kết quả 18 partition.
>
# Xử lý Hourly bằng Pig và thu thập log bằng Flume

Phiên bản kiểm thử: Pig 0.18.0, Hadoop 3.3.6, Flume 1.11.0 trên WSL Ubuntu 24.04. Run cũ nằm trong vùng `tv3_runs` để audit; quy ước tích hợp Hive là CSV UTF-8 với 23 cột vật lý trong curated, `year` và `parameter_code` lấy từ partition HDFS.

## Đầu vào và schema

- Raw PM2.5 2020: `/air_quality/raw/hourly/year=2020/parameter_code=88101/hourly_88101_2020.csv` (2.078.803.463 byte trên HDFS).
- CSV UTF-8 có header và quoted fields; Pig dùng `CSVExcelStorage` từ `/opt/pig/lib/piggybank.jar` với `SKIP_INPUT_HEADER`. Mỗi lệnh xử lý một file, vì vậy `source_file`, năm và mã chất được truyền tường minh. Không dùng `split(',')`.
- 24 cột theo [Data Contract](00_Docs/DATA_CONTRACT.md): `state_code, county_code, site_num, parameter_code, poc, latitude, longitude, datum, parameter_name, date_local, time_local, date_gmt, time_gmt, sample_measurement, units_of_measure, mdl, uncertainty, qualifier, method_type, method_code, method_name, state_name, county_name, date_of_last_change`.
- Mã định danh giữ dạng chuỗi, kể cả số 0 đầu. Các cột nullable là latitude, longitude, mdl, uncertainty, qualifier, date_of_last_change. Giá trị số hợp lệ được cast sang double. Ngày giữ dạng ISO `YYYY-MM-DD` trong CSV để TV4 cast thành DATE khi nạp Hive. Không đổi đơn vị, không đổi giá trị âm, không loại qualifier hay nghi trùng.

## Quy tắc kiểm định

`01_validate_hourly.pig` kiểm tra các cột không được khai báo nullable trong Data Contract có giá trị, chuỗi số dạng thập phân/khoa học, ngày Gregorian thực (`YYYY-MM-DD`, gồm quy tắc năm nhuận và thế kỷ), giờ `HH:mm` hoặc `HH:mm:ss`, vĩ độ trong [-90, 90], kinh độ trong [-180, 180], và cột thứ 25 bất thường. Một dòng lỗi xuất hiện đúng một lần ở reject; `reject_reason` có thể gồm nhiều mã: `MISSING_REQUIRED`, `INVALID_NUMERIC`, `INVALID_COORDINATE`, `INVALID_DATE`, `INVALID_TIME`, `EXTRA_FIELD`. Các bộ đếm lỗi theo nhóm có thể cộng vượt số reject. `extra_column` giữ nội dung cột thứ 25 khi có; parser hiện chưa bảo toàn toàn bộ phần dư nếu một dòng có từ 26 cột trở lên.

Giới hạn còn lại: `NO_MULTILINE` không hỗ trợ newline nằm trong quoted field; thiếu cột nullable cuối dòng có thể không phân biệt với ô rỗng; chuỗi số có lũy thừa quá lớn cần kiểm tra riêng khả năng tràn `DOUBLE`. Các trường hợp này cần preflight CSV theo từng dòng trước khi khẳng định kiểm định cấu trúc/kiểu số tuyệt đối. Từ điển TV1 mô tả quy tắc số hữu hạn và khóa nghi trùng nhưng chưa có phê duyệt riêng của TV4 về toàn bộ quy tắc reject.

`02_clean_normalize.pig` ghi curated 23 cột vật lý, bỏ `parameter_code` khỏi CSV để Hive lấy từ partition; schema logic vẫn gồm 24 cột. Reject giữ 29 cột (24 cột gốc, cột dư thứ 25, source_file, source_year, source_parameter_code, reject_reason). Vì `CSVExcelStorage` chỉ bỏ một header khi đọc thư mục gồm nhiều part file, bước clean và quality còn lọc dòng header lặp bằng giá trị `state_code` (mã bang EPA thực là mã số). `03_quality_summary.pig` ghi `record_counts`, `missing_by_column`, `qualifier_counts` và `duplicate_summary`. `build_hive_quality.py` tạo thêm CSV 9 cột theo DDL TV4: `file_name,year,parameter_code,input_rows,valid_rows,reject_rows,duplicate_candidates,missing_by_column,qualifier_counts`. Hai trường thống kê chi tiết dùng chuỗi `tên=đếm;tên=đếm`, tên được percent-encode UTF-8 để tránh dấu phân cách; `(EMPTY)` thành `%28EMPTY%29`. Khóa nghi trùng là state + county + site + parameter + POC + ngày/giờ local + method code. `duplicate_candidate_rows` đếm số dòng vượt quá một trong mỗi nhóm nghi trùng; không loại dòng nào.

## Chạy và kiểm tra

**Phân biệt chạy mẫu và chạy tích hợp:** các lệnh/script trong mục này mô tả thành phần TV3 và các lượt test mẫu. Khi đưa vào pipeline chung, TV2 là người tích hợp cấu hình, đường dẫn, run ID và chạy trên máy SUN; TV3 hỗ trợ giải thích logic, xác nhận output và sửa lỗi thuộc script Pig/Flume. Evidence của lượt tích hợp phải lấy từ đúng run ID trên máy SUN, không lấy dòng `Success!` của một lượt mẫu riêng để thay thế.

Trong WSL với Java/Hadoop/Pig đã cấu hình, từ repo:

```bash
bash 06_Pig/scripts/run_tv3_sample.sh test
bash 06_Pig/scripts/run_tv3_sample.sh sample
```

`test` đọc 10.000 dòng từ `/home/admin1/air_quality_data/tv3_test/hourly_sample.csv`, chạy Pig local. Có thể đặt `TV3_TEST_INPUT` để kiểm thử fixture riêng. `sample` đọc file 2,08 GB trên HDFS bằng Pig MapReduce local runner. `TV3_YEAR` và `TV3_PARAMETER_CODE` mặc định 2020/88101 và đổi đường dẫn raw cùng metadata đầu ra; `TV3_SAMPLE_INPUT` có thể trỏ tới HDFS input thử riêng. Wrapper tạo run ID UTC riêng (hoặc dùng `AQ_RUN_ID`), từ chối ghi vào output đã tồn tại, dừng với exit code khác 0 nếu một bước lỗi. Mỗi lần chạy có ba log Pig, report CSV, `hive_quality_summary.csv` và `row_count_reconciliation.txt` trong `10_Evidence/TV3/runs/<run_id>/`. `verify_run.py` đọc lại từng dòng curated/reject bằng CSV parser, kiểm tra 23/29 cột và đối chiếu `input_rows = valid_rows + reject_rows`. HDFS output thử nằm tại `/air_quality/tv3_runs/<run_id>/` với `annotated`, `validation_report`, `curated`, `reject`, `quality/*`. Nếu validation thành công nhưng bước sau cần sửa, dùng `resume_from_annotated.sh <HDFS run root> <suffix mới>` để ghi vào path con mới và giữ lại output cũ cho audit.

Để thử nhánh lỗi:

```bash
python3 06_Pig/tests/build_invalid_fixture.py /home/admin1/air_quality_data/tv3_test/hourly_sample.csv /tmp/tv3_invalid_fixture.csv
TV3_TEST_INPUT=/tmp/tv3_invalid_fixture.csv bash 06_Pig/scripts/run_tv3_sample.sh test
```

Fixture hiện có 5 dòng tổng hợp: 2 curated và 3 reject. Nó kiểm tra 29/02 của năm nhuận, 30/02, năm thế kỷ 1900/2000, tọa độ đúng biên và vượt biên. [Báo cáo fixture](10_Evidence/TV3/runs/tv3_20261211T181328Z_34979/validation_report.csv). Không dùng fixture để suy ra chất lượng dữ liệu PM2.5 2020.

## Flume

`05_Flume/flume.conf` là template Spooling Directory Source → File Channel → HDFS Sink. Script smoke test sao chép một log JSON đã đóng từ spool gốc sang spool thử riêng; bản gốc không bị Flume đổi tên. Chạy:

```bash
AQ_LOG_SPOOL="$HOME/air_quality_data/logs/spool" bash 05_Flume/scripts/run_flume_smoke.sh
```

Script render config cho lần chạy, khởi động agent 45 giây, đọc log từ HDFS và so sánh byte với nguồn. Mặc định sink là `/air_quality/logs/flume/<run_id>/`; đặt `TV3_FLUME_HDFS_ROOT=/air_quality/logs/flume` để file log nằm trực tiếp tại thư mục mà DDL TV4 đọc. Prefix file HDFS riêng cho từng run tránh đọc nhầm log khác. File Channel/checkpoint nằm trong `$HOME/air_quality_data/tv3_flume/runs/<run_id>/channel`. Agent dùng đường dẫn spool/config riêng; với vận hành lâu dài, render đủ bốn placeholder trong `flume.conf` rồi chạy `flume-ng agent --name agent --conf /opt/flume/conf --conf-file <config>`. Kiểm tra tiến trình bằng `pgrep -af 'org.apache.flume.node.Application'`; dừng đúng PID agent bằng `kill -TERM <PID>`. Sau đó kiểm tra file HDFS của đúng run. File đã đưa vào spool không được sửa sau khi agent nhận.

`05_Flume/scripts/write_processing_log.py` ghi atomically mỗi sự kiện JSONL đã đóng, tự sinh `job_id` nếu chưa cấp, giữ count chưa biết là JSON `null`. Wrapper Pig ghi một log `SUCCESS` vào spool sau khi đọc lại số dòng và fsck thành công; path log nằm trong `pig_processing_log_path.txt`. Không tạo file đang ghi trực tiếp trong spool.

### Lần chạy PM2.5 2020 ngày 12/12/2026

Run kiểm định gốc nằm ở `/air_quality/tv3_runs/tv3_20261211T181419Z_36053/`. Validation và quality report cùng ghi 7.528.605 input, 7.528.605 valid, 0 reject, 0 ngày sai và 0 tọa độ ngoài khoảng. Output curated gốc 24 cột được giữ nguyên để audit. Từ annotated của run này, `resume_from_annotated.sh` tạo output Hive CSV 23 cột tại `/air_quality/tv3_runs/tv3_20261211T181419Z_36053/hive_csv_v1/`. Đã đọc lại 7.528.605 dòng curated, 0 reject; HDFS fsck `HEALTHY`. Bản bàn giao chính thức nằm tại các path dưới đây.

Các run thử cũ không dùng để bàn giao. Pig hiện lọc header lặp ở từng part file trước khi tạo curated và quality; run mới đã kiểm tra lại số dòng sau bước đó.

## Bàn giao TV4 và TV5

| Dataset | Đường dẫn thử | Format | Header | Partition/metadata |
| --- | --- | --- | --- | --- |
| Curated | `/air_quality/curated/measurements/year=2020/parameter_code=88101/` | CSV UTF-8, 23 cột vật lý | Mỗi part file có header | `year` và `parameter_code` là partition; không nằm trong file |
| Reject | `/air_quality/reject/hourly/year=2020/parameter_code=88101/` | CSV UTF-8, 29 cột | Mỗi part file có header | Giữ 24 trường raw, source và reject_reason; mẫu này 0 dòng reject |
| Quality cho Hive | `/air_quality/output/pig/quality_summary/quality_2020_88101_tv3_20261211T181419Z_36053_hive_csv_v1.csv` | CSV UTF-8, 9 cột theo DDL TV4 | Có header | `missing_by_column`, `qualifier_counts` là chuỗi tên=đếm phân tách bằng `;` |
| Log Flume cho Hive | `/air_quality/logs/flume/processing_log_tv3_flume_20261212T041527Z_373.1797048931822` | JSONL, 1 event SUCCESS | Không có header | `run_id=tv3_20261211T181419Z_36053`, đúng `file_name` và count |

Đã chốt CSV cho lần tích hợp mẫu và xuất vào path chính thức bằng `bash 06_Pig/scripts/publish_hive_handoff.sh /air_quality/tv3_runs/tv3_20261211T181419Z_36053/hive_csv_v1`. Script từ chối ghi đè path đã tồn tại. TV4 cần chạy DDL và xác minh Hive đọc đúng `COUNT(*) = 7528605`, `parameter_code=88101`, ngày/số đo, mã có số 0 đầu, dấu phẩy trong trường quoted và NULL; máy TV3 chưa cài Hive nên phần kiểm tra này thuộc TV4. TV5 gọi wrapper sau khi raw đã sẵn, dùng một `AQ_RUN_ID` duy nhất cho cả pipeline; retry với run ID mới để không ghi đè. Điều kiện thành công: exit code 0, report và file part có dữ liệu, `row_count_reconciliation.txt` khớp, HDFS fsck không missing/corrupt. Agent Flume chạy riêng với DAG.

Ví dụ staging để TV4 thử đọc sample (chưa chạy vì máy này chưa có Hive; nhánh TV4 đã có DDL chính thức tương ứng):

```sql
CREATE EXTERNAL TABLE tv3_hourly_sample_staging (
  state_code STRING, county_code STRING, site_num STRING,
  poc STRING, latitude STRING, longitude STRING,
  datum STRING, parameter_name STRING, date_local STRING, time_local STRING,
  date_gmt STRING, time_gmt STRING, sample_measurement STRING,
  units_of_measure STRING, mdl STRING, uncertainty STRING, qualifier STRING,
  method_type STRING, method_code STRING, method_name STRING,
  state_name STRING, county_name STRING, date_of_last_change STRING
)
PARTITIONED BY (year INT, parameter_code STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = ',', 'quoteChar' = '"')
STORED AS TEXTFILE
LOCATION '/air_quality/curated/measurements'
TBLPROPERTIES ('skip.header.line.count' = '1');
```

TV4 chạy `MSCK REPAIR TABLE tv3_hourly_sample_staging` trước khi truy vấn. Cần xác nhận SerDe xử lý đúng escaped quote, header ở từng part file và đối chiếu `COUNT(*) = 7528605` trước khi tạo view cast `DOUBLE`/`DATE`. Không khai báo partition column trùng với cột dữ liệu trong DDL chính thức.
