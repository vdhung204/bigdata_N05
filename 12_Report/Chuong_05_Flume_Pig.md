# Chương 5 Thu thập log và xử lý dữ liệu Hourly

## 5.1 Phạm vi và đầu vào

TV3 nhận CSV Hourly đã nạp vào HDFS, không tải lại ZIP EPA. Mẫu kiểm thử đại diện là PM2.5 (`88101`) năm 2020 tại `/air_quality/raw/hourly/year=2020/parameter_code=88101/hourly_88101_2020.csv`, kích thước 2.078.803.463 byte. File có 24 trường EPA, header và các chuỗi có dấu phẩy được quote. Data Contract của nhóm giữ mã định danh ở dạng chuỗi, cả giờ local và GMT, đơn vị đo, qualifier và thông tin phương pháp.

## 5.2 Thu thập log bằng Flume

Agent Flume 1.11.0 dùng Spooling Directory Source, File Channel và HDFS Sink. Log của pipeline là JSONL gồm `timestamp`, `run_id`, `job_id`, `file_name`, `component`, `status`, `input_rows`, `output_rows`, `reject_rows`, `message`. Count chưa xác định ghi JSON `null`. File log được đóng hoàn toàn trước khi đưa vào spool; agent không nhận file đang ghi. Lần bàn giao Hive đặt file Flume trực tiếp dưới `/air_quality/logs/flume/` để khớp vị trí đọc của TV4; prefix tên file riêng tránh gộp log từ các run.

Smoke test ngày 12/12/2026 sao chép một log ingestion thật từ spool gốc sang spool thử riêng và đưa lên `/air_quality/logs/flume/tv3_flume_20261211T165837Z_24472/`. HDFS có một file `processing_log` 334 byte. Một lần thử khác chuyển log Pig của run kiểm định chặt 7.528.605 dòng lên `/air_quality/logs/flume/tv3_flume_20261211T182912Z_39301/`. Cả hai file tải lại từ HDFS so khớp byte với log nguồn; log nguồn vẫn ở spool gốc. [Config](../05_Flume/flume.conf) · [Lệnh smoke test](../05_Flume/scripts/run_flume_smoke.sh) · [Log Pig đầy đủ trên HDFS](../10_Evidence/TV3/runs/tv3_flume_20261211T182912Z_39301/hdfs_received.jsonl)

Sau khi xuất bản curated cho Hive, Flume chuyển event `tv3_20261211T181419Z_36053_hive_csv_v1_final_success` vào `/air_quality/logs/flume/processing_log_tv3_flume_20261212T041527Z_373.1797048931822`. Log đọc lại từ HDFS có đúng `file_name=hourly_88101_2020.csv`, 7.528.605 input/output và 0 reject; so khớp byte với nguồn. [Minh chứng log bàn giao](../10_Evidence/TV3/runs/tv3_flume_20261212T041527Z_373/hdfs_received.jsonl)

## 5.3 Kiểm định và chuẩn hóa bằng Pig

Pig 0.18.0 dùng `CSVExcelStorage` để đọc quoted CSV và bỏ header. Script validation kiểm tra trường bắt buộc theo Data Contract, chuỗi số, ngày Gregorian thực kể cả năm nhuận/thế kỷ, giờ, vĩ độ [-90, 90], kinh độ [-180, 180] và cột dư. Mỗi bản ghi nhận một `reject_reason` có thể gồm nhiều mã. Script clean xuất 23 cột vật lý trong curated để Hive lấy thêm `year` và `parameter_code` từ partition, tạo schema logic 24 trường; cast số sang double và giữ NULL, đơn vị, qualifier, method. Reject giữ 24 trường nguồn, cột dư thứ 25 nếu có, source_file, năm, mã chất và lý do. Không loại dữ liệu chỉ vì measurement âm hoặc nghi trùng.

Quality summary ghi số dòng input/valid/reject theo source_file, năm, mã chất; missing theo cột; phân bố qualifier kể cả `(EMPTY)`; và số nhóm/record nghi trùng theo khóa do TV1 đề xuất. Các bộ đếm lỗi theo nhóm là số lần xuất hiện lỗi, nên tổng các nhóm có thể vượt số bản ghi reject. Một file CSV 9 cột được tạo thêm để khớp DDL quality của TV4; thống kê missing/qualifier được mã hóa thành chuỗi `tên=đếm` phân tách bằng dấu `;`.

## 5.4 Kết quả đã xác minh

| Phạm vi | Input | Curated | Reject | Kiểm tra |
| --- | ---: | ---: | ---: | --- |
| Tập 10.000 dòng local | 10.000 | 10.000 | 0 | Báo cáo lưu và đọc lại; `input = curated + reject` |
| Fixture ngày và tọa độ 5 dòng | 5 | 2 | 3 | 30/02, 29/02/1900 và tọa độ vượt biên vào reject; 29/02/2020 và 29/02/2000 hợp lệ |
| PM2.5 2020 đầy đủ, kiểm ngày và tọa độ chặt | 7.528.605 | 7.528.605 | 0 | 0 `INVALID_DATE`, 0 `INVALID_COORDINATE`; đọc lại từng part CSV, 24 cột curated, HDFS fsck `HEALTHY` |
| PM2.5 2020 bản bàn giao Hive từ annotated đã kiểm định | 7.528.605 | 7.528.605 | 0 | Đọc lại từng part CSV, 23 cột vật lý và 2 partition; quality 9 cột, HDFS fsck `HEALTHY` |

Các tập thử dùng output riêng theo `run_id`, không ghi đè curated/reject đã nghiệm thu. Tập 10.000 dòng đầu tiên có qualifier `6` ở 417 dòng và qualifier rỗng ở 9.583 dòng. Với toàn bộ PM2.5 2020, quality summary ghi 7.528.605 giá trị `uncertainty` rỗng và 7.180.058 giá trị `qualifier` rỗng; 32 giá trị qualifier phân biệt, tổng các nhóm bằng 7.528.605. Không có nhóm nghi trùng theo khóa TV1 trong tập này. Curated chiếm 1.806.391.041 byte trên HDFS. Thời gian Pig báo cho run mới: validation 4 phút 18 giây, clean 2 phút 51 giây, quality 6 phút 38 giây; đây là thời gian từng lệnh, không gồm thời gian đọc lại.

Run gốc để audit là `/air_quality/tv3_runs/tv3_20261211T181419Z_36053/`; curated 24 cột của run này không được dùng trực tiếp với DDL TV4. Từ annotated đã kiểm định, TV3 chạy lại clean và quality vào `hive_csv_v1`, đọc lại 7.528.605 dòng curated 23 cột, 0 reject, rồi xuất bản dưới `/air_quality/curated/measurements/year=2020/parameter_code=88101/`, `/air_quality/reject/hourly/year=2020/parameter_code=88101/` và `/air_quality/output/pig/quality_summary/`. Output chính thức fsck `HEALTHY`. Pig lọc header lặp ở từng part file trước khi tạo curated và quality. [Đối chiếu run bàn giao](../10_Evidence/TV3/runs/tv3_20261211T181419Z_36053/hive_csv_v1/row_count_reconciliation.txt) · [Path chính thức](../10_Evidence/TV3/runs/tv3_20261211T181419Z_36053/hive_csv_v1/published_paths.txt) · [Quality 9 cột](../10_Evidence/TV3/runs/tv3_20261211T181419Z_36053/hive_csv_v1/hive_quality_summary.csv) · [Fixture ngày và tọa độ](../10_Evidence/TV3/runs/tv3_20261211T181328Z_34979/validation_report.csv)

## 5.5 Giới hạn và tích hợp Hive

Output mẫu đã được xuất theo CSV có header ở từng part file và partition `year/parameter_code`, khớp thứ tự cột staging của DDL TV4 trên nhánh riêng. TV4 còn cần xác nhận bằng truy vấn Hive thật: `COUNT(*) = 7.528.605`, ngày/số được cast đúng, mã có số 0 đầu và quoted fields không lệch cột. Ở thời điểm chạy mẫu thành phần ngày 12/12, Hive chưa được xác nhận trên máy TV3 và chưa thể kết luận tích hợp Hive từ mẫu này. Sau đó, trong lượt tích hợp mở rộng ngày 14–15/12, TV2 đã trực tiếp ghép và chạy batch Flume/Pig trên máy SUN; phần mã nguồn/logic Flume-Pig do TV3 phát triển và bàn giao. Kết quả 18 partition được ghi ở mục 5.6 bên dưới. Parser hiện không hỗ trợ newline nằm trong quoted field; số dạng lũy thừa quá lớn còn cần kiểm tra tràn `DOUBLE`. Không suy rộng kết quả 18 partition sang 36 file Hourly. [Hướng dẫn chạy và bàn giao](../README_processing.md)


## 5.6. Kết quả tích hợp Flume/Pig trên máy SUN — 18 partition

Sau các lượt kiểm thử thành phần nêu trên, TV2 tiếp nhận mã nguồn, cấu hình và hướng dẫn Flume/Pig do TV3 bàn giao, điều chỉnh theo môi trường chung và trực tiếp vận hành batch tích hợp trên máy SUN. TV3 vẫn là chủ sở hữu phần logic/script Flume-Pig và phối hợp giải thích, kiểm tra schema, xử lý lỗi chuyên môn; không gán các lượt chạy mẫu của TV3 thành lượt vận hành batch trên SUN.

Phạm vi tích hợp là ba năm 2023–2025 và sáu mã EPA, tương ứng 18 partition. Bảng quality summary có 18 dòng, mỗi dòng ứng với một cặp năm/mã thông số:

| Chỉ tiêu | Kết quả |
|---|---:|
| Partition Curated | 18/18 |
| Curated part files | 229 |
| Quality CSV | 18 |
| Flume logs | 18 |
| Input rows | 89.363.969 |
| Valid rows | 89.363.969 |
| Reject rows | 0 |
| Duplicate candidates | 0 |
| Reject part files | 0 |

Với từng partition, số dòng đầu vào bằng số dòng hợp lệ; không có bản ghi bị loại và không có nhóm nghi trùng theo khóa kiểm định trong quality summary. Không có reject part file vì số reject bằng 0; đây không phải dấu hiệu bỏ qua công đoạn reject. Stage manifest ghi nhận 229 Curated part files được tái sử dụng sau khi xác minh SHA-256; 18 quality CSV và 18 Flume logs được stage vào môi trường Hive Docker. [Stage manifest](../10_Evidence/TV4/tv3_three_year_stage_20261215T162455Z/stage_manifest.json) · [Quality summary 18 partition](../10_Evidence/TV4/tv3_three_year_stage_20261215T162455Z/quality_summary.tsv) · [Log tích hợp Hive](../10_Evidence/TV4/host_runs/tv4_full_pipeline_20261215T162455Z.log).

Phạm vi 18 partition là kết quả tích hợp 2023–2025, không phải toàn bộ 36 ZIP Hourly 2020–2025. Dataset nguồn vẫn có 36 ZIP; không suy rộng kết quả Curated sang sáu năm.


## 5.7. Kiểm định lại đầu ra bằng Airflow

Ngày 16/12/2026, DAG chính kiểm định chỉ đọc các đầu ra của 18 partition: task HDFS đối chiếu curated, quality và reject; task Flume đọc 18 JSONL và xác minh sự kiện Pig SUCCESS theo run/file. Cả hai task đạt SUCCESS trong lượt nghiệm thu cuối. Không khởi động Flume agent hoặc chạy Pig lại trong lượt này; chưa kiểm chứng retry Flume bằng agent thật. [HDFS evidence](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/hdfs.json) · [Flume evidence](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/flume.json).
