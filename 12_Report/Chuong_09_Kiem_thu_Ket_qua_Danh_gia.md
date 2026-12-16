# Chương 9 Kiểm thử, kết quả thực hiện và đánh giá hệ thống

## 9.1. Mục tiêu và phạm vi nghiệm thu

Chương này tổng hợp kết quả kiểm thử theo các tầng của pipeline EPA AQS, từ dữ liệu nguồn, lưu trữ HDFS, MySQL/JDBC, xử lý Flume/Pig, phân tích Hive đến Dashboard. Mỗi kết quả được ghi kèm phạm vi và minh chứng; việc một thành phần có mã nguồn hoặc kiểm thử mô phỏng không được xem là bằng chứng thành phần đó đã chạy end-to-end trên dịch vụ thật.

Cần phân biệt hai phạm vi dữ liệu:

- **Dữ liệu nguồn:** 36 ZIP Hourly, gồm sáu mã thông số trong sáu năm 2020–2025. Manifest ghi tổng dung lượng nén 1.397.053.515 byte.
- **Phạm vi Curated/Hive đã tích hợp:** 18 partition, gồm sáu mã thông số trong ba năm 2023–2025. Đây là phạm vi của lượt tích hợp ngày 14–15/12/2026, không phải kết quả xử lý đủ 36 ZIP.

TV2 là người trực tiếp tiếp nhận, điều chỉnh môi trường và vận hành tích hợp các phần TV3/TV4 trên máy SUN. TV3 sở hữu logic và mã nguồn Flume/Pig; TV4 sở hữu DDL/HiveQL, Data Contract và logic phân tích; TV5 sở hữu DAG Airflow và Dashboard. TV2 tiếp tục là đầu mối triển khai/chạy tích hợp TV5 trên SUN. Cách phân công này được dùng nhất quán khi mô tả người phát triển thành phần và người thực thi lượt tích hợp.

## 9.2. Kết quả thu thập và lưu trữ dữ liệu

### 9.2.1. Dữ liệu Hourly và HDFS

TV1 bàn giao manifest của 36 ZIP Hourly. TV2 kiểm tra tệp nguồn, nạp dữ liệu Hourly raw và dữ liệu bổ trợ lên HDFS theo cấu trúc phân vùng năm và mã thông số. Kết quả kiểm kê HDFS được ghi trong evidence TV2:

| Nhóm dữ liệu | Số tệp CSV | Dung lượng |
|---|---:|---:|
| Hourly raw | 36 | 45.905.751.710 byte |
| Site và Monitor raw | 2 | 166.715.936 byte |
| Daily AQI raw | 6 | 158.120.402 byte |
| JDBC export | 3 | 330.044.539 byte |
| **Tổng các nhóm CSV** | **47** | **46.560.632.587 byte** |

Báo cáo fsck tổng hợp ghi nhận 48 tệp, 374 block và 46.560.634.196 byte; phần chênh 1.609 byte là tệp báo cáo bổ sung. Tại thời điểm kiểm tra, HDFS có trạng thái HEALTHY, một DataNode, replication factor bằng 1, không có missing block hoặc corrupt block.

Trạng thái HEALTHY xác nhận block có thể đọc được ở thời điểm kiểm tra, không chứng minh khả năng dự phòng khi DataNode hoặc ổ đĩa hỏng. Đây là môi trường HDFS một DataNode phục vụ triển khai và thử nghiệm cục bộ, không phải cụm HA.

### 9.2.2. MySQL và Java JDBC

Ba bảng quan hệ được nạp vào cơ sở dữ liệu `air_quality`:

| Bảng | Số dòng CSV | Số dòng MySQL | Số dòng JDBC xuất |
|---|---:|---:|---:|
| `aqs_sites` | 20.994 | 20.994 | 20.994 |
| `aqs_monitors` | 370.090 | 370.090 | 370.090 |
| `daily_aqi_by_county` | 1.955.380 | 1.955.380 | 1.955.380 |
| **Tổng** | **2.346.464** | **2.346.464** | **2.346.464** |

TV2 sử dụng Java JDBC và MySQL Connector/J để xuất ba bảng sang HDFS. Kiểm tra xác nhận header, số cột, khóa và số dòng. Không mô tả đây là kết quả chạy Sqoop; nếu đề bài bắt buộc Sqoop thì cần xác nhận phương án thay thế với giảng viên.

Minh chứng: [TV2 final validation](../10_Evidence/TV2/tv2_final_validation.txt), [MySQL import log](../10_Evidence/TV2/mysql_import.log), [JDBC import log](../10_Evidence/TV2/jdbc_import.log).

## 9.3. Kết quả tích hợp Flume/Pig — 18 partition

TV3 chuẩn bị mã nguồn, cấu hình, schema và quy tắc validate/clean/quality. TV2 tiếp nhận các thành phần này, điều chỉnh theo môi trường HDFS chung và trực tiếp chạy batch tích hợp trên máy SUN. Các lượt chạy mẫu/fixture của TV3 là minh chứng phát triển thành phần; kết quả mở rộng được đối chiếu bằng stage manifest, quality summary và log của lượt tích hợp.

Phạm vi gồm 2023–2025 × sáu mã EPA, tổng cộng 18 partition:

| Chỉ tiêu | Kết quả |
|---|---:|
| Curated partition | 18/18 |
| Curated part files | 229 |
| Quality CSV | 18 |
| Flume logs | 18 |
| Input rows | 89.363.969 |
| Valid rows | 89.363.969 |
| Reject rows | 0 |
| Duplicate candidates | 0 |
| Reject part files | 0 |

Với cả 18 partition, quality summary xác nhận số dòng đầu vào bằng số dòng hợp lệ, không có dòng reject và không có nhóm nghi trùng theo khóa kiểm định. Không có reject part file vì số reject bằng 0; không được diễn giải thành bỏ qua công đoạn reject. Stage manifest ghi nhận 229 Curated part files được tái sử dụng sau khi xác minh SHA-256; 18 quality CSV và 18 Flume logs được stage cho bước Hive.

Minh chứng: [Stage manifest](../10_Evidence/TV4/tv3_three_year_stage_20261215T162455Z/stage_manifest.json), [Quality summary 18 partition](../10_Evidence/TV4/tv3_three_year_stage_20261215T162455Z/quality_summary.tsv), [TV3 full checks](../10_Evidence/TV4/tv3_full_20261215T163138Z/tv3_full_checks.log).

## 9.4. Kết quả tích hợp Hive và phân tích AQI

TV4 phát triển DDL/HiveQL, cấu hình Hive 4.0.1 Docker Compose, truy vấn phân tích và Data Contract. TV2 trực tiếp tiếp nhận, kết hợp dữ liệu JDBC cùng Curated/Quality/Flume, điều chỉnh đường dẫn và chạy lượt tích hợp Hive trên máy SUN; TV4 phối hợp xác nhận schema và kết quả.

Kết quả truy vấn Hive xác nhận:

- 18/18 partition Hourly trong phạm vi 2023–2025.
- 89.363.969 dòng trong bảng fact Hourly.
- Các trường bắt buộc của fact có đủ 89.363.969 giá trị hợp lệ.
- Quality reconciliation khớp 89.363.969 input = 89.363.969 valid + 0 reject; 0 duplicate candidates.
- 14.326 sự kiện AQI được đối chiếu độc lập với CSV Daily AQI.
- Sáu view Parquet cốt lõi được xuất để bàn giao Dashboard.

Sáu view Parquet gồm `dashboard_kpi`, `dashboard_station_map`, `dashboard_trend`, `dashboard_aqi_events`, `dashboard_data_quality` và `dashboard_pipeline_status`. Export có 14 Parquet part files; riêng bản đồ trạm có chín part. Kích thước gói export khoảng 3,6 MB và checksum 28/28 mục đạt.

**Giới hạn filesystem:** Hive 4.0.1 chạy bằng Docker Compose, dùng named volume và URI `file:/air_quality`. Compose không mount NameNode WSL2 của TV2. Vì vậy, kết quả chứng minh Hive xử lý dữ liệu đã stage trong Docker volume; không chứng minh Hive đọc trực tiếp HDFS WSL2.

Minh chứng: [TV4 host pipeline log](../10_Evidence/TV4/host_runs/tv4_full_pipeline_20261215T162455Z.log), [TV3/TV4 checks](../10_Evidence/TV4/tv3_full_20261215T163138Z/tv3_full_checks.log), [Export counts](../10_Evidence/TV4/full_export_20261215T162455Z/export_counts.tsv), [SHA-256](../10_Evidence/TV4/full_export_20261215T162455Z/export_sha256.txt).

## 9.5. Kết quả tích hợp Dashboard TV5 trên export 18 partition

TV5 phát triển ứng dụng Streamlit sáu trang; TV2 trực tiếp cài dependencies, cấu hình đường dẫn export và chạy kiểm thử trên máy SUN. Export được đọc trực tiếp từ workspace TV2 tại `11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z`; không copy hoặc sửa dữ liệu gốc.

Ngày 16/12/2026, TV2 đặt `AQ_DASHBOARD_DATA_DIR` và `AQ_DASHBOARD_FULL_EXPORT_DIR` cùng trỏ tới export TV4 rồi chạy:

~~~bash
python -m unittest discover -s tests -v
~~~

Kết quả: **Ran 11 tests in 14.552s — OK**. Bài kiểm thử chuyên biệt `test_tv4_full_export_18_partitions_on_all_six_pages` đạt. Bộ kiểm thử bao gồm các luồng đọc export thật, render sáu trang, bộ lọc hạt, xử lý sự kiện export và ánh xạ tên mã EPA.

| Chỉ tiêu kiểm thử | Kết quả |
|---|---:|
| Tổng số kiểm thử | 11 |
| Thành công | 11 |
| Thất bại | 0 |
| Quality rows | 18 |
| Hourly input / valid | 89.363.969 / 89.363.969 |
| Reject / duplicate candidates | 0 / 0 |
| AQI events | 14.326 |
| Dashboard pages | 6 |
| Parquet part files theo export counts | 14 |

Các cảnh báo `No runtime found` và `missing ScriptRunContext` xuất hiện do Streamlit được gọi trong chế độ unittest/bare mode; các bài kiểm thử đều kết thúc `ok`.

PR #10 cập nhật nhãn sáu thông số EPA, bộ lọc phạm vi trạm, nhãn mức AQI nội bộ, bảng chất lượng và thông báo trạng thái Airflow đã được merge vào `main` bằng commit `aefa03c5efc289f3a9f3c78d42f42159bec9124a`. GitHub Actions run #30 đạt các kiểm tra tĩnh và unit test thuộc workflow.

Kết quả 11/11 là bằng chứng kiểm thử tự động trên export thật. Ảnh giao diện người dùng gửi trước khi sửa UI không được xem là ảnh nghiệm thu sau sửa; cần chụp lại sáu trang và kiểm tra thao tác tải CSV sau khi chạy bản `main` mới.

Minh chứng: [TV2 Dashboard integration 16/12](../10_Evidence/TV2/dashboard_tv5_integration_20261216.md), [PR #10](https://github.com/vdhung204/bigdata_N05/pull/10), [TV5 Dashboard README](../09_Dashboard/README.md).

## 9.6. Kết quả nghiệm thu điều phối Airflow trên handoff 18 partition

Sau khi hoàn thành tích hợp các đầu ra TV3/TV4 và Dashboard, TV5 phát triển DAG kiểm định handoff hiện có; TV2 trực tiếp cấu hình, triển khai và chạy DAG trên máy SUN, TV5 phối hợp rà soát mã nguồn. Khác với DAG xử lý dữ liệu từ RAW đến Dashboard, DAG hiện hành trên nhánh \`main\` là **DAG nghiệm thu chỉ đọc**. DAG kiểm tra các artefact đã được tạo từ lượt bàn giao TV4 có run ID \`20261215T162455Z\`; không chạy lại các công đoạn biến đổi dữ liệu.

Lượt nghiệm thu cuối được kích hoạt ngày 16/12/2026 với thông tin:

| Thuộc tính | Kết quả |
|---|---|
| DAG ID | \`epa_air_quality_pipeline\` |
| Airflow run ID | \`manual__tv5_final_acceptance_20261216T044502Z\` |
| Source handoff | \`20261215T162455Z\` |
| Phạm vi | 18 partition: 2023–2025 × sáu mã EPA |
| Trạng thái DAG | **SUCCESS** |
| Thời điểm hoàn tất | 16/12/2026, 11:48:28 (UTC+7) |

DAG gồm năm task, thực hiện theo quan hệ phụ thuộc để chỉ công bố báo cáo khi tất cả kiểm định đều thành công:

| Task | Nội dung kiểm định | Kết quả |
|---|---|---|
| \`validate_hdfs_curated_quality_18\` | Kiểm tra 18 thư mục Curated, part files, stage manifest, quality CSV và reject | SUCCESS |
| \`validate_hive_partitions_quality_18\` | Kiểm tra 18 partition staging/fact, quality summary và KPI Hive | SUCCESS |
| \`validate_dashboard_parquet_6\` | Đọc sáu Parquet view, đối chiếu schema và số dòng với Hive | SUCCESS |
| \`validate_flume_jsonl_18\` | Đọc 18 Flume JSONL hiện có và xác minh sự kiện Pig SUCCESS tương ứng | SUCCESS |
| \`publish_validation_evidence\` | Tổng hợp kết quả thành JSON và Markdown theo run ID | SUCCESS |

### 9.6.1. Kiểm định HDFS và chất lượng Curated

Kết quả đọc chỉ từ HDFS xác nhận đủ 18 partition trong phạm vi nghiệm thu, gồm 229 Curated part files với tổng dung lượng 19.224.861.388 byte và 18 quality CSV được xác minh. Các chỉ tiêu chất lượng:

| Chỉ tiêu | Kết quả |
|---|---:|
| Partition Curated | 18/18 |
| Curated part files | 229 |
| Quality CSV đã xác minh | 18 |
| Input rows | 89.363.969 |
| Valid rows | 89.363.969 |
| Reject rows | 0 |
| Duplicate candidates | 0 |
| Non-empty reject part files | 0 |

Không có reject part file vì số dòng reject bằng 0; đây không phải là bỏ qua công đoạn kiểm tra reject. Task HDFS chỉ thực hiện các thao tác đọc/kiểm kê, không ingestion hoặc chạy Pig lại.

### 9.6.2. Kiểm định Hive

Hive xác nhận đủ 18 partition fact và 18 partition staging. Bảng quality summary có 18 dòng, tương ứng 18 partition; tổng input/valid/reject/duplicate lần lượt là 89.363.969 / 89.363.969 / 0 / 0. Bảng KPI có một dòng và khớp các tổng số liệu này.

Task chỉ truy vấn metastore và các bảng tổng hợp; không quét lại 89.363.969 dòng fact và không thực hiện Hive DDL, INSERT hoặc LOAD trong lượt nghiệm thu.

### 9.6.3. Kiểm định sáu Dashboard Parquet views

DAG đọc đủ sáu view Parquet và đối chiếu số dòng với bảng Hive tương ứng. Cả sáu schema và row count đều khớp:

| View | Số file | Số dòng Parquet | Số dòng Hive |
|---|---:|---:|---:|
| \`dashboard_kpi\` | 1 | 1 | 1 |
| \`dashboard_station_map\` | 9 | 20.987 | 20.987 |
| \`dashboard_trend\` | 1 | 76.336 | 76.336 |
| \`dashboard_aqi_events\` | 1 | 14.326 | 14.326 |
| \`dashboard_data_quality\` | 1 | 18 | 18 |
| \`dashboard_pipeline_status\` | 1 | 37 | 37 |
| **Tổng** | **14** | **91.705** | **91.705** |

Tổng số dòng ở hàng cuối chỉ là phép cộng số dòng của sáu view khác hạt dữ liệu, không phải số dòng dữ liệu Hourly duy nhất.

Manifest export ghi nhận chênh lệch dung lượng byte ở cả sáu view. Bộ kiểm định lưu lại các chênh lệch này, nhưng không coi đó là lỗi dữ liệu vì số file, schema và row count đối chiếu với Hive đều đạt:

| View | Byte theo manifest | Byte thực tế | Chênh lệch |
|---|---:|---:|---:|
| \`dashboard_kpi\` | 2.982 | 2.950 | -32 |
| \`dashboard_station_map\` | 1.486.147 | 1.474.531 | -11.616 |
| \`dashboard_trend\` | 1.402.871 | 1.391.987 | -10.884 |
| \`dashboard_aqi_events\` | 670.160 | 664.956 | -5.204 |
| \`dashboard_data_quality\` | 8.506 | 8.430 | -76 |
| \`dashboard_pipeline_status\` | 8.818 | 14.300 | +5.482 |

Do đó, kết luận kiểm định Parquet là đạt về khả năng đọc, schema và số dòng; sai khác byte được công khai để truy vết, không bị che đi và cũng không bị diễn giải thành sai khác số dòng.

### 9.6.4. Kiểm định Flume JSONL

Task đọc 18 Flume JSONL hiện có, đọc được 18 JSON events và xác minh 18 file có sự kiện Pig SUCCESS tương ứng. Đây là kiểm định log đã tồn tại; DAG không khởi động, cấu hình lại hoặc kiểm thử retry Flume agent trong lượt chạy này.

### 9.6.5. Ranh giới thực thi và kết luận Airflow

Lượt chạy trên chỉ đọc HDFS, Hive, Flume JSONL và Dashboard Parquet đã tồn tại; đầu ra mới của DAG là bộ evidence trong \`10_Evidence/TV5/airflow_validation/<run_id>/\`. Các công đoạn **không được thực thi** trong lượt nghiệm thu gồm:

- RAW ingestion và upload dữ liệu mới lên HDFS.
- JDBC import.
- Khởi động Flume agent.
- Pig cleaning.
- Hive DDL/INSERT/LOAD hoặc ghi bảng.
- Dashboard export/copy/overwrite.

Vì vậy, kết quả chứng minh Airflow đã điều phối thành công một lượt **kiểm định chỉ đọc** cho handoff 18 partition; không chứng minh Airflow đã điều phối toàn tuyến từ RAW đến Dashboard, không chứng minh đã xử lý đủ 36 ZIP nguồn và không thay thế bằng chứng retry Flume agent thật.

**Giới hạn filesystem vẫn được giữ nguyên:** Hive TV4 sử dụng Docker named volume với URI \`file:/air_quality\`. Lượt kiểm định Hive thành công không chứng minh Hive đọc trực tiếp HDFS WSL2 của TV2.

Minh chứng: [Airflow acceptance summary](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/summary.md), [summary JSON](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/summary.json), [HDFS check](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/hdfs.json), [Hive check](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/hive.json), [Dashboard check](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/dashboard.json), [Flume check](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/flume.json).

## 9.7. Tổng hợp kết quả và mức độ hoàn thành

| Thành phần | Kết quả đã có | Trạng thái |
|---|---|---|
| Dataset TV1 | 36 ZIP Hourly nguồn, manifest, checksum và từ điển dữ liệu | Đã bàn giao; phạm vi audit sâu phải nêu đúng |
| HDFS TV2 | 36 Hourly raw và dữ liệu bổ trợ; fsck không missing/corrupt block tại thời điểm kiểm tra | Đạt trong môi trường một DataNode; không có HA |
| MySQL/JDBC TV2 | Ba bảng 2.346.464 dòng; ba CSV JDBC xuất đúng số dòng | Đạt theo kiểm tra cấu trúc và số dòng |
| Flume/Pig TV3 — tích hợp bởi TV2 | 18 partition; 89.363.969 input/valid; 0 reject; 0 duplicate candidates; 229 Curated parts; 18 quality CSV và 18 Flume logs | Đạt trong phạm vi 2023–2025 |
| Hive TV4 — tích hợp bởi TV2 | 18 partition; 89.363.969 fact rows; 14.326 AQI events; sáu Parquet views | Đạt trên Docker named volume |
| Dashboard TV5 — tích hợp bởi TV2 | Sáu trang; 11/11 test PASS trên export 18 partition; sáu Parquet views tiếp tục được Airflow đối chiếu với Hive | Đạt kiểm thử tự động và kiểm định dữ liệu; ảnh UI/CSV thủ công sau sửa còn cần capture |
| Airflow TV5 — triển khai bởi TV2 | DAG 5 task kiểm định chỉ đọc; final acceptance SUCCESS; HDFS, Hive, Dashboard, Flume và publish evidence đều SUCCESS | Đạt nghiệm thu kiểm định handoff 18 partition; chưa nghiệm thu ETL end-to-end |
| Báo cáo | Chương 1–8 là bản thảo theo từng thành viên; Chương 9 tổng hợp evidence tích hợp | Cần review chéo, đồng bộ Chương 7 với DAG hiện hành và ghép bản Word/PDF cuối |

## 9.8. Hạn chế và hướng hoàn thiện

1. **Phạm vi dữ liệu:** 36 ZIP là phạm vi nguồn; Curated/Hive mới nghiệm thu 18 partition 2023–2025. Cần xử lý phần còn lại nếu yêu cầu đồ án đòi đủ sáu năm.
2. **HDFS:** môi trường có một DataNode, replication factor 1; chưa có dự phòng dữ liệu như cụm phân tán nhiều DataNode.
3. **Hive filesystem:** Hive chạy trên Docker named volume và URI \`file:/air_quality\`; chưa chứng minh kết nối trực tiếp HDFS WSL2.
4. **Dashboard:** 11/11 kiểm thử tự động đạt và sáu Parquet views đã được đối chiếu schema/row count với Hive. Cần bổ sung ảnh chụp sáu trang sau sửa UI, kiểm tra bộ lọc và tải CSV thủ công. Hai view mở rộng \`dashboard_trend_detail\` và \`dashboard_aqi_daily\` chưa có trong gói bàn giao sáu view hiện hành.
5. **Airflow:** DAG hiện hành nghiệm thu handoff theo chế độ chỉ đọc, không thực hiện ingestion, JDBC import, Flume agent, Pig cleaning, Hive writes hoặc Dashboard export. Nếu yêu cầu đồ án cần Airflow thực thi toàn tuyến, cần xây dựng và nghiệm thu một DAG execution riêng; không dùng run read-only hiện tại làm bằng chứng ETL end-to-end. Chưa có ca retry Flume bằng agent thật.
6. **Tài liệu Airflow:** Chương 7 cần TV5 rà soát và đồng bộ mô tả DAG cũ 10 task/sample với DAG 5 task read-only hiện hành trên \`main\`.
7. **Công cụ theo yêu cầu học phần:** nhóm dùng Java JDBC thay Sqoop và Airflow thay Oozie theo phương án triển khai. Nếu đề bài bắt buộc công cụ gốc, cần có xác nhận của giảng viên và mô tả đúng công cụ thực tế.
8. **Báo cáo:** các chương cần được tác giả chuyên môn xác nhận; TV2 kiểm tra tính nhất quán số liệu, phạm vi, hình/bảng, nguồn và định dạng trước khi phát hành.

Từ các kết quả trên, nhóm đã xây dựng được luồng lưu trữ và xử lý dữ liệu có thể truy vết, kiểm tra được 18 partition Hourly qua Pig/Hive, đối chiếu các sự kiện AQI và hiển thị dữ liệu trên sáu trang Dashboard. Airflow đã thực hiện thành công một lượt kiểm định chỉ đọc cho các đầu ra hiện có của 18 partition. Tuy nhiên, báo cáo chỉ kết luận đạt ở đúng phạm vi đã có minh chứng; không khẳng định đã xử lý đủ 36 partition Curated hoặc hoàn thành Airflow ETL end-to-end khi các công đoạn đó chưa được chạy và lưu log tương ứng.
