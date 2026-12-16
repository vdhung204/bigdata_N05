# Hướng dẫn chung và phân công N05 — cập nhật 16/12/2026

> **Tài liệu điều hành hiện hành.** Bản này thay thế các mốc tiến độ/trạng thái cũ trong hướng dẫn 15/12. Không xóa dữ liệu, log hoặc minh chứng lịch sử.
>
> **Phân biệt phạm vi:** dataset nguồn vẫn có 36 ZIP Hourly (6 mã × 6 năm, 2020–2025). Phạm vi Curated/Hive đã nghiệm thu hiện tại là **18 partition** (6 mã × 3 năm, 2023–2025). Không ghi 18 partition thành 36 partition đã xử lý.
>
> **Phân biệt người làm thành phần và người tích hợp/vận hành:** TV3 và TV4 chuẩn bị mã nguồn, cấu hình/truy vấn và các lượt chạy mẫu của phần mình. TV2 là người trực tiếp tiếp nhận, ghép các phần TV3/TV4 vào pipeline chung, điều chỉnh cấu hình/đường dẫn theo môi trường thực tế và chạy tích hợp trên máy SUN của TV2. TV5 phụ trách phát triển Airflow/Dashboard; giai đoạn tiếp theo TV2 tiếp tục là đầu mối tích hợp và chạy trên SUN, TV5 phối hợp xử lý mã nguồn và xác nhận kết quả. Không được ghi TV3/TV4 đã tự chạy toàn bộ pipeline trên máy SUN nếu minh chứng không thể hiện điều đó.

## 1. Phạm vi và kết quả thực tế

- Nguồn: US EPA AQS qua AirData.
- 36 ZIP Hourly nguồn: 2020–2025; sáu mã 44201, 42401, 42101, 42602, 88101, 81102.
- Manifest TV1 ghi 1.397.053.515 byte ZIP. TV2 đã nạp dữ liệu Hourly raw lên HDFS; dữ liệu raw vẫn là bộ nguồn đầy đủ.
- Phạm vi TV3/TV4 đã chạy Curated/Hive: 2023–2025 × sáu mã = **18/18 partition**.
- Daily AQI là dữ liệu theo hạt/ngày, không phải monitor/giờ.

### 1.1 Kết quả TV3 → TV4

Run staging: 20261215T162455Z.

| Chỉ tiêu | Kết quả |
|---|---:|
| Curated partition | 18/18 |
| Curated part files | 229 |
| Quality CSV | 18 |
| Flume log | 18 |
| Input rows | 89.363.969 |
| Valid rows | 89.363.969 |
| Reject rows | 0 |
| Duplicate candidates | 0 |
| Reject part files | 0 |

Curated SHA-256 đã được xác minh. Không có reject part file vì quality summary ghi nhận 0 reject; không diễn giải đây là thiếu bước reject.

### 1.2 Kết quả Hive/Parquet của lượt tích hợp TV2 trên SUN, theo thành phần TV4

TV4 chuẩn bị DDL/HiveQL, cấu hình và hợp đồng dữ liệu; TV2 tiếp nhận, tích hợp và chạy Hive trên máy SUN. Host export được tạo từ lượt tích hợp này và bàn giao tiếp cho TV5:

Host export: 11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z/

Sáu bộ Parquet cốt lõi:
1. dashboard_kpi
2. dashboard_station_map
3. dashboard_trend
4. dashboard_aqi_events
5. dashboard_data_quality
6. dashboard_pipeline_status

Tổng 14 part files: station map có 9 part; năm bộ còn lại mỗi bộ 1 part. Dung lượng khoảng 3,6 MB. Kiểm tra checksum 28/28 mục đạt.

**Giới hạn lưu trữ:** Hive 4.0.1 chạy bằng Docker Compose. Log ghi URI file:/air_quality và dữ liệu nằm trong named volume Docker. Compose chưa mount NameNode HDFS của WSL2. Chưa có bằng chứng Hive đọc trực tiếp HDFS TV2/TV3.

## 2. Phân công thành viên

| TV | Người phụ trách | Phạm vi chịu trách nhiệm | Chương | Trạng thái |
|---|---|---|---|---|
| TV1 | Vương Đức Hùng | EPA dataset, 36 ZIP nguồn, manifest, SHA-256, data dictionary, kiểm định nguồn | 1, 3 | Đã có manifest 36 ZIP và bộ dữ liệu nguồn. Phần kiểm định sâu theo dòng phải ghi đúng phạm vi có evidence; không tự ghi đã kiểm định sâu toàn bộ 36 file. |
| TV2 | Trần Thái Dương | HDFS, MySQL, Java JDBC; **đầu mối tích hợp/vận hành trên máy SUN**: tiếp nhận, ghép, cấu hình và chạy phần Flume/Pig của TV3, Hive của TV4; tiếp tục tích hợp Airflow/Dashboard của TV5; thu thập evidence và ghép báo cáo | 2, 4; phần tích hợp/vận hành Chương 9 | Đã nạp 36 Hourly raw và 8 CSV bổ trợ; MySQL có 3 bảng; Java JDBC đã xuất dữ liệu. Ngoài phần TV2 tự phụ trách, TV2 trực tiếp tích hợp và chạy các phần TV3/TV4 trên SUN; TV3/TV4 cung cấp mã nguồn/cấu hình và kết quả mẫu, phối hợp rà soát. Tiếp theo TV2 tích hợp TV5 trên cùng máy. |
| TV3 | Lê Thị Quỳnh Anh | Phát triển/hoàn thiện script và cấu hình Flume, Pig validate/clean/quality; chuẩn bị fixture, file mẫu, schema và hướng dẫn bàn giao Curated/Reject | 5 | Đã có mã nguồn và các lượt chạy mẫu/evidence thành phần. Phần tích hợp và chạy phạm vi mở rộng trên máy SUN do TV2 thực hiện; TV3 phối hợp giải thích logic, kiểm tra kết quả và xử lý lỗi thuộc mã TV3. Không ghi lượt chạy mẫu là TV3 tự vận hành toàn bộ batch tích hợp. |
| TV4 | Đoàn Tiến Đạt | Phát triển DDL/HiveQL, cấu hình Hive 4.0.1 Docker Compose, logic partition/AQI/analytics, Data Contract và hướng dẫn xuất Parquet; chuẩn bị dữ liệu/truy vấn mẫu | 6; review kết quả Chương 9 | Đã chuẩn bị mã nguồn, cấu hình và lượt chạy mẫu. TV2 là người tích hợp Hive vào môi trường chung và thực hiện lượt chạy tích hợp trên máy SUN; TV4 phối hợp xác nhận DDL, truy vấn, schema và kết quả. Kết quả 18 partition được ghi theo evidence của lượt tích hợp, không mặc định là TV4 tự vận hành trên máy SUN. |
| TV5 | Nguyễn Duy Biền | Phát triển Airflow DAG, preflight, orchestration, Streamlit Dashboard sáu trang và demo; cung cấp hướng dẫn, requirements và hỗ trợ tích hợp | 7, 8 | Dashboard đã chạy kiểm thử trên export TV4 18 partition: 11/11 test PASS trên SUN; PR #10 sửa nhãn EPA, phạm vi bản đồ, bảng chất lượng và trạng thái Airflow đã merge main. Cần chụp lại/kiểm tra trực quan sáu trang sau sửa giao diện. Airflow live end-to-end và retry Flume thật vẫn chưa nghiệm thu; TV2 trực tiếp tích hợp/chạy trên SUN, TV5 hỗ trợ code và xác nhận. |

### 2.1 Review chéo

- TV1 sở hữu manifest, data dictionary và mô tả nguồn; TV2 đối chiếu đường dẫn, dung lượng và số dòng nạp.
- TV2 sở hữu HDFS/MySQL/JDBC và **chịu trách nhiệm tích hợp/vận hành tập trung trên SUN**. TV2 đã tiếp nhận phần TV3/TV4, ghép các script/cấu hình vào môi trường của mình, xử lý đường dẫn/dependency và chạy các lượt tích hợp; TV2 tiếp tục là đầu mối chạy tích hợp TV5.
- TV3 sở hữu phần phát triển logic Flume/Pig, script, fixture và hướng dẫn thành phần; các lượt chạy mẫu của TV3 là minh chứng phát triển thành phần, không tự động chứng minh TV3 đã chạy batch tích hợp trên SUN.
- TV4 sở hữu DDL/HiveQL, truy vấn, logic phân tích và Data Contract; các lượt chạy mẫu của TV4 là minh chứng phát triển thành phần. TV2 thực hiện tích hợp Hive và chạy trên SUN; TV4 hỗ trợ review kết quả.
- TV5 sở hữu mã nguồn DAG/Dashboard; TV2 triển khai, cấu hình và chạy tích hợp trên SUN, TV5 hỗ trợ xử lý lỗi và xác nhận kết quả ứng dụng.
- TV2 tổng hợp evidence vận hành tích hợp và ghép báo cáo; TV2 không tự nhận quyền tác giả mã nguồn TV3/TV4/TV5 hoặc sửa kết quả chuyên môn mà không trao đổi.

## 3. Phân công chương báo cáo

| Chương | Người viết chính | Review chéo |
|---|---|---|
| 1 — Bối cảnh, bài toán, mục tiêu, phạm vi | TV1 | TV4 rà tính nhất quán với phân tích |
| 2 — Tổng quan AQS, Hadoop và công nghệ | TV2 | TV3 rà mô tả công cụ xử lý |
| 3 — Dataset, cách tải, cấu trúc, chất lượng | TV1 | TV2 đối chiếu manifest/số liệu |
| 4 — HDFS, MySQL, Java JDBC | TV2 | TV1 đối chiếu nguồn/metadata |
| 5 — Flume, Pig, làm sạch và chuẩn hóa | TV3 | TV2 rà đường dẫn; TV4 rà schema |
| 6 — Hive, truy vấn, phân tích và AQI | TV4 | TV3 rà schema; TV5 rà Data Contract |
| 7 — Apache Airflow và điều phối | TV5 | TV4 rà dependency đầu ra |
| 8 — Dashboard và hướng dẫn sử dụng | TV5 | TV4 xác nhận số liệu/tên view |
| 9 — Kiểm thử, kết quả, đánh giá | Mỗi người viết kết quả phần mình; TV4 tổng hợp bảng kiểm thử | Cả nhóm duyệt |
| Kết luận | TV1 soạn bản đầu; cả nhóm thống nhất | TV2 biên tập |
| Tài liệu tham khảo | Mỗi người cung cấp nguồn phần mình | TV1 rà nguồn dataset; TV2 chuẩn hóa |
| Slide/demo | Mỗi người 1–2 slide phần mình; TV5 ghép demo giao diện | Cả nhóm |

## 4. Trạng thái theo thành phần

| Thành phần | Đã có | Còn thiếu / giới hạn |
|---|---|---|
| TV1 Dataset | 36 ZIP nguồn, manifest, SHA-256, data dictionary | Không khẳng định kiểm định sâu theo dòng cả 36 ZIP nếu chưa có evidence |
| TV2 HDFS/JDBC + tích hợp | 36 Hourly raw, CSV bổ trợ, 3 bảng MySQL, Java JDBC; trực tiếp tích hợp/chạy Flume-Pig của TV3 và Hive của TV4 trên SUN | HDFS single DataNode; audit 16/12 ghi 18 under-replicated blocks, 0 corrupt/missing. Không coi là cluster HA; tiếp tục tích hợp TV5 |
| TV3 Flume/Pig | Mã nguồn, fixture, cấu hình và lượt chạy mẫu; bàn giao logic Curated/Reject/quality/log | TV2 thực hiện tích hợp và chạy phạm vi mở rộng trên SUN; không ghi TV3 tự chạy batch tích hợp nếu không có evidence riêng |
| TV4 Hive | DDL/HiveQL, Docker Compose, truy vấn, Data Contract và lượt chạy mẫu | TV2 thực hiện tích hợp Hive và chạy trên SUN; chưa chứng minh Hive đọc trực tiếp HDFS WSL2, dữ liệu ở Docker volume |
| TV5 Airflow | DAG 10 task, scope sample/sample_pm, preflight, P1 hardening và kiểm thử mã nguồn/mock | Chưa chạy full 18 partition qua DAG; chưa có end-to-end thật toàn tuyến; chưa có retry Flume thật |
| TV5 Dashboard | 6 trang, đọc CSV/Parquet, hỗ trợ Parquet multipart; publisher đã thống nhất 6 view cốt lõi bắt buộc + 2 view mở rộng tùy chọn | 11/11 test PASS trên export TV4 18 partition ngày 16/12/2026, bao gồm test render sáu trang và đối chiếu 18 quality rows, 89.363.969 input/valid rows, 14.326 AQI events. Cần kiểm tra trực quan sau sửa giao diện và lưu ảnh/CSV tải thực tế; chưa đánh dấu Airflow live. |
| Báo cáo | Có phân công chương và tài liệu chuyên môn | TV2 đồng bộ số liệu, ảnh/log, giới hạn, phiên bản và phát hành bản master |

## 5. Quy chuẩn môi trường

- Mỗi người chỉ cài công cụ cần cho vai trò; không bắt cả nhóm cài toàn bộ Hadoop stack.
- Không cài Python package vào Python hệ thống; dùng venv riêng cho Dashboard và Airflow.
- Không commit ZIP/CSV nguồn lớn, JAR tải ngoài, mật khẩu, token hoặc Parquet lớn.
- Không format NameNode đã có dữ liệu; không chạy docker compose down -v nếu cần giữ named volume.
- Mỗi lần chạy phải có run ID, đường dẫn output, exit code, log và số liệu đối chiếu.
- Không dùng log cũ, mock hoặc fixture làm bằng chứng cho lần chạy thật mới.

| Thành viên | Công cụ chính | Không bắt buộc |
|---|---|---|
| TV1 | Trình duyệt, Python kiểm định, Git/Excel | Hadoop, MySQL, Pig, Hive, Airflow |
| TV2 | Máy tích hợp SUN: Ubuntu/WSL2, Java 8, Hadoop 3.3.6, MySQL 8.0.46, Connector/J 8.0.33; môi trường Flume 1.11.0/Pig 0.18.0; Docker Desktop/Compose + Hive 4.0.1; tiếp tục dựng Python venv/Airflow/Dashboard cho TV5 | TV2 là máy chạy tích hợp; không cần cài trùng dịch vụ trên máy TV3/TV4 nếu họ chỉ phát triển và chạy mẫu |
| TV3 | Môi trường phát triển/thử mẫu Flume 1.11.0, Pig 0.18.0, Java 8, Hadoop client | Không mặc định là máy chạy batch tích hợp chung |
| TV4 | Docker Desktop, Compose v2, Hive 4.0.1 để phát triển/kiểm thử thành phần và chuẩn bị DDL/query | Không mặc định là máy chạy tích hợp chung trên SUN |
| TV5 | Python venv, Airflow 3.4.0/Python 3.11 theo constraints, Streamlit, Plotly, PyDeck | TV2 sẽ triển khai/chạy tích hợp trên SUN; TV5 hỗ trợ code và review |

Dashboard hiện dùng PyDeck; không ghi Folium là thư viện bản đồ đang dùng nếu mã nguồn không dùng Folium.

## 6. Khôi phục môi trường Dashboard trên Ubuntu/WSL2

Kết quả chạy bằng Python 3.12.3 không có pandas **chưa phải lỗi Parquet hoặc lỗi Dashboard**. Chỉ là Python đó chưa cài dependencies. Từ gốc repo:

~~~bash
cd ~/bigdata_N05_tv2_full_review
sudo apt update
sudo apt install -y python3.12-venv
# Lệnh venv trước đã thất bại vì thiếu ensurepip; chỉ xóa thư mục venv tạo dở này.
rm -rf 09_Dashboard/.venv-linux
python3 -m venv 09_Dashboard/.venv-linux
source 09_Dashboard/.venv-linux/bin/activate
python -m pip install --upgrade pip
python -m pip install -r 09_Dashboard/requirements-lock.txt
python -m pip check
python -c "import pandas, pyarrow, streamlit, plotly; print('DASHBOARD_DEPS_OK')"

export AQ_DASHBOARD_DATA_DIR="$PWD/11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z"
cd 09_Dashboard
python -m unittest discover -s tests -v
python -m streamlit run app.py
~~~

Lệnh trên sửa đúng lỗi `ensurepip is not available` của Python 3.12.3 trên Ubuntu bằng cách cài gói `python3.12-venv`. Không dùng `sudo pip`; chỉ cài dependencies vào `09_Dashboard/.venv-linux`. Sau khi cài xong, chạy lại các lệnh từ gốc repository. Nếu `apt` không tìm thấy gói đúng phiên bản, kiểm tra `python3 --version` rồi cài gói `python3-venv` tương ứng với interpreter mặc định.

### Cách nhận export

- Nếu TV5 chạy cùng máy có export, trỏ AQ_DASHBOARD_DATA_DIR tới thư mục sáu view ở trên.
- Nếu TV5 ở máy khác, chuyển đủ sáu thư mục Parquet qua kênh chia sẻ đã thống nhất và kiểm tra checksum trước khi chạy.
- Không giả định TV5 có thể đọc trực tiếp Docker named volume hoặc HDFS.
- Kiểm tra đủ sáu trang, mã địa lý có số 0 đầu, filter, chart và CSV download; lưu ảnh/log và số dòng thực tế.
- dashboard_trend_detail và dashboard_aqi_daily là hai view mở rộng, chưa có trong lần bàn giao sáu view này. Thiếu hai view mở rộng không được làm hỏng sáu view cốt lõi.

## 7. Giới hạn Airflow hiện tại

DAG epa_air_quality_pipeline có 10 task: validate_input, preflight, upload_raw_hdfs, jdbc_import, pig_clean, verify_flume_logs, hive_load, hive_analysis, validate_outputs, export_dashboard.

- Scope trong DAG chỉ gồm sample và sample_pm.
- full chỉ được kiểm tra ở manifest/raw TV2; không phải DAG full end-to-end.
- Flume agent chạy độc lập, không chạy daemon trong BashOperator.
- Preflight cần HDFS, MySQL reader, Connector/J, Beeline/HiveServer2, Pig, Flume agent/spool và executable trên worker.
- Publisher hiện khai báo 8 export, trong khi TV4 đã bàn giao 6 export cốt lõi. TV5 phải sửa quy ước sáu bắt buộc + hai tùy chọn, hoặc tạo đủ hai export mở rộng trước khi bắt buộc chúng.
- Publisher mặc định lấy file qua HDFS dfs -get; TV4 hiện ghi trong Docker volume local. Phải thống nhất cách chuyển file từ host/volume sang Airflow worker; không giả định Parquet đã có trên HDFS.
- Chỉ đánh dấu end-to-end khi có DAG run thật, task log thật, run ID thống nhất, output Hive và Dashboard đọc đúng export của run đó.
- Cần lưu xác nhận giảng viên nếu Airflow thay Oozie hoặc Java JDBC thay Sqoop trong trường hợp công cụ gốc là bắt buộc.

## 8. Điều kiện bàn giao

| Người gửi → người nhận | Bắt buộc gửi | Điều kiện nhận |
|---|---|---|
| TV1 → TV2/TV3/TV4 | Manifest 36 ZIP, checksum, data dictionary, quality report, link nguồn | Số file/size/hash đối chiếu được; chỉ rõ phạm vi kiểm định sâu |
| TV2 → TV3/TV4/TV5 | HDFS paths, raw, 3 CSV JDBC, số dòng, log, cách truy cập | Đọc được dữ liệu; không chia sẻ password/token |
| TV3 → TV4/TV5 | Curated/reject/quality/log, schema, partition, row counts, checksum, run ID | 18 partition đúng phạm vi; input = valid + reject; evidence thật |
| TV4 → TV5 | 6 Parquet export, schema, kiểu, đơn vị, số dòng, checksum, cách chuyển file | Đọc được đủ 6 view; xác định rõ Docker volume hay HDFS |
| TV5 → cả nhóm | DAG, requirements, Dashboard, hướng dẫn, test, Graph/Grid, log | Dashboard đọc export mới; live integration phân biệt rõ với mock |
| TV1–TV5 → TV2 | Chương báo cáo, hình/bảng, nguồn, log, hạn chế | Tác giả xác nhận nội dung; số liệu truy về evidence |

## 9. Việc tiếp theo

1. **Dashboard tự động:** đã đạt 11/11 kiểm thử trên export TV4 18 partition tại SUN; PR #10 đã merge vào `main`.
2. **Dashboard trực quan:** TV2 mở lại bản `main` mới, rà lại sáu trang sau sửa giao diện, kiểm tra bộ lọc thông số, bản đồ, tải CSV; lưu ảnh và CSV thật vào `10_Evidence/TV2`/`10_Evidence/TV5`.
3. **Publisher local source:** chạy publisher với `AQ_DASHBOARD_SOURCE_DIR` trên SUN, đối chiếu checksum bundle; chưa coi unit test publisher là bằng chứng copy local đã chạy thật.
4. **Airflow:** TV2 cấu hình preflight và chạy DAG `sample` hoặc `sample_pm` trên dịch vụ thật khi đủ HDFS, MySQL/JDBC, Pig, Flume và HiveServer2; TV5 hỗ trợ code. DAG hiện không hỗ trợ full 18 partition.
5. **Flume retry:** chỉ nghiệm thu sau ca retry có Flume agent thật, trạng thái `up_for_retry`, lần chạy lại thành công và log HDFS cùng run ID.
6. **Báo cáo:** TV2 ghép Chương 9 từ evidence tích hợp; các tác giả TV1/TV3/TV4/TV5 xác nhận chương chuyên môn của mình. Không ghi Airflow live E2E hoặc retry thật khi chưa có log.
7. **Rà soát cuối:** TV1 xác nhận dataset; TV3 logic Flume/Pig; TV4 số liệu Hive/AQI; TV5 DAG/Dashboard; TV2 định dạng, số liệu, tham chiếu và bản master.

## 10. Không tự ý thực hiện

- Không hdfs namenode -format trên HDFS đang có dữ liệu.
- Không docker compose down -v nếu cần giữ dữ liệu Hive.
- Không xóa /air_quality, curated/reject, quality, Flume logs hoặc evidence cũ trước khi sao lưu/đối chiếu.
- Không chạy lại ingestion/Pig/Hive trên target đã tồn tại; script có chủ đích từ chối ghi đè.
- Không push Parquet/raw ZIP lớn, mật khẩu hoặc token lên Git.
- Không báo 36/36 Curated hoặc Airflow full thành công dựa trên 18 partition và kiểm tra manifest.

## 11. Tài liệu chuẩn

- [Data Contract](DATA_CONTRACT.md)
- [Dataset TV1](../README_dataset.md)
- [Storage TV2](../README_storage.md)
- [Processing TV3](../README_processing.md)
- [Hive TV4](../07_Hive/README.md)
- [Airflow TV5](../08_Airflow/README.md)
- [Dashboard TV5](../09_Dashboard/README.md)
- [Evidence TV4](../10_Evidence/TV4/README.md)
- [Evidence TV5](../10_Evidence/TV5/README.md)
- [Quy trình báo cáo](03_QUY_TRINH_VIET_VA_TONG_HOP_BAO_CAO_CAP_NHAT_20261216.md)
- [Kế hoạch tích hợp](02_KE_HOACH_TICH_HOP_VA_NGHIEM_THU_CAP_NHAT_20261216.md)
