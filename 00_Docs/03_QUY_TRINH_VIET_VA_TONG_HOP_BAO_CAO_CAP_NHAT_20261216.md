# Quy trình viết và tổng hợp báo cáo N05 — cập nhật 16/12/2026

## 1. Nguyên tắc

Mỗi thành viên tự viết phần chuyên môn được giao dựa trên mã nguồn, dữ liệu và kết quả chạy thật. **TV2 không chỉ làm HDFS/MySQL/JDBC và ghép báo cáo mà còn là đầu mối tích hợp/vận hành thực tế trên máy SUN.** TV3 và TV4 chuẩn bị mã nguồn, cấu hình/truy vấn và các lượt chạy mẫu của phần mình; TV2 tiếp nhận, ghép, điều chỉnh theo môi trường chung và chạy tích hợp Flume/Pig/Hive trên SUN. Với TV5, TV5 phát triển DAG/Dashboard, còn TV2 triển khai và chạy tích hợp trên SUN; TV5 phối hợp xử lý code và xác nhận kết quả. TV2 không nhận quyền tác giả mã nguồn của thành viên khác, không viết thay nội dung chuyên môn và không tự sửa số liệu khi chưa hỏi tác giả.

Mọi số liệu phải ghi kèm phạm vi, run ID hoặc snapshot, môi trường chạy và đường dẫn minh chứng. Phân biệt:
- Dataset nguồn: 36 ZIP Hourly trong giai đoạn 2020–2025.
- Phạm vi Curated/Hive đã nghiệm thu: 18 partition, sáu mã EPA trong ba năm 2023–2025.
- Airflow: DAG 10 task hiện hỗ trợ sample/sample_pm; chưa nghiệm thu full 18 partition end-to-end.
- Hive TV4: chạy trong Docker Compose, dữ liệu hiện nằm trong named volume local; chưa chứng minh Hive đọc trực tiếp HDFS TV2.
- **Trách nhiệm thực thi tích hợp:** TV2 là người trực tiếp ghép và chạy các phần TV3/TV4 trên máy SUN; các lượt chạy mẫu của TV3/TV4 là minh chứng phát triển/thử thành phần, không thay thế minh chứng của lượt tích hợp trên SUN. TV2 tiếp tục thực hiện phần tích hợp TV5.

## 2. Phân công chương và review

| Phần | Người viết chính | Người kiểm tra chéo |
|---|---|---|
| Chương 1 — Bối cảnh, bài toán, mục tiêu, phạm vi | TV1 — Vương Đức Hùng | TV4 kiểm tra tính nhất quán với phân tích |
| Chương 2 — Tổng quan AQS, Hadoop và công nghệ | TV2 — Trần Thái Dương | TV3 rà mô tả công cụ xử lý |
| Chương 3 — Dataset, tải, cấu trúc, chất lượng | TV1 — Vương Đức Hùng | TV2 đối chiếu manifest/số liệu |
| Chương 4 — HDFS, MySQL, Java JDBC | TV2 — Trần Thái Dương | TV1 đối chiếu nguồn/metadata |
| Chương 5 — Flume, Pig, làm sạch và chuẩn hóa | TV3 — Lê Thị Quỳnh Anh | TV2 rà đường dẫn và bổ sung phần triển khai/tích hợp trên SUN; TV4 rà schema |
| Chương 6 — Hive, truy vấn, phân tích và AQI | TV4 — Đoàn Tiến Đạt | TV2 bổ sung phần cấu hình, tích hợp và chạy Hive trên SUN; TV3 rà schema; TV5 rà Data Contract |
| Chương 7 — Apache Airflow và điều phối | TV5 — Nguyễn Duy Biền | TV2 triển khai/chạy trên SUN; TV4 rà dependency đầu ra |
| Chương 8 — Dashboard và hướng dẫn sử dụng | TV5 — Nguyễn Duy Biền | TV2 triển khai/chạy trên SUN; TV4 xác nhận số liệu/tên view |
| Chương 9 — Kiểm thử, kết quả và đánh giá | Mỗi người viết kết quả thành phần; TV2 tổng hợp minh chứng chạy tích hợp trên SUN; TV4 hỗ trợ tổng hợp bảng kiểm thử | Cả nhóm duyệt |
| Kết luận | TV1 soạn bản đầu; cả nhóm thống nhất | TV2 biên tập |
| Tài liệu tham khảo | Mỗi người cung cấp nguồn phần mình | TV1 rà nguồn dataset; TV2 chuẩn hóa |

## 3. Cấu trúc tối thiểu của mỗi chương

1. Mục tiêu công đoạn và vai trò trong pipeline.
2. Đầu vào: nguồn, file, schema, đường dẫn và phạm vi.
3. Công cụ, phiên bản và môi trường thực tế.
4. Các bước thực hiện, cấu hình và lệnh/script quan trọng.
5. Ảnh/log minh chứng của lần chạy thật.
6. Đầu ra: đường dẫn, schema, số dòng, dung lượng hoặc kết quả.
7. Cách kiểm thử/đối chiếu để chứng minh kết quả.
8. Nhận xét, giới hạn, lỗi đã gặp và cách xử lý.

Không đưa ảnh minh họa giả làm minh chứng. Không đưa mật khẩu, token hoặc dữ liệu nhạy cảm vào tài liệu.

## 4. Các con số và cách diễn đạt phải thống nhất

| Nội dung | Cách ghi đúng |
|---|---|
| Dataset nguồn | 36 ZIP Hourly, 2020–2025, sáu mã EPA |
| Manifest TV1 | 1.397.053.515 byte ZIP theo manifest |
| Raw TV2 | Đã nạp 36 Hourly raw lên HDFS; không đồng nghĩa đã xử lý Curated đủ 36 partition |
| Tích hợp TV2 | TV2 trực tiếp tích hợp và chạy các phần TV3/TV4 trên SUN; TV2 tiếp tục triển khai TV5. Ghi rõ host, run ID và log của từng lượt thực thi. |
| Curated TV3/TV4 | 18/18 partition, 2023–2025 × sáu mã; số liệu là kết quả của phạm vi tích hợp, không dùng để gán sai người vận hành |
| Chất lượng 18 partition | 89.363.969 input = 89.363.969 valid; 0 reject; 0 duplicate candidates |
| File Curated | 229 part files |
| Quality/Flume | 18 quality CSV và 18 Flume logs |
| Hive TV4 | 89.363.969 fact rows; sáu Parquet exports |
| AQI | 14.326 sự kiện đối chiếu với CSV nguồn; Daily AQI ở grain hạt/ngày |
| Storage Hive | Docker named volume, URI file:/air_quality; chưa chứng minh HDFS trực tiếp |
| Airflow | DAG 10 task, sample/sample_pm; chưa nghiệm thu full 18 partition |
| Dashboard | Sáu trang; export hiện tại có sáu view cốt lõi; hai view mở rộng chưa có trong gói TV4 lần này |

Không dùng số liệu của mẫu PM2.5 năm 2020 (7.528.605 dòng, 5.484 dòng xu hướng, 20.987 vị trí trạm) thay cho kết quả 18 partition. Chỉ nhắc các số đó trong phần lịch sử nghiệm thu mẫu ngày 13/12.

## 5. Quy chuẩn định dạng

- Khổ A4; lề thống nhất do TV2 chốt cho toàn báo cáo.
- Times New Roman; nội dung 12–13 pt; bảng 9–11 pt nếu cần.
- Dùng Heading Styles của Word/WPS; mục lục tạo tự động.
- Đoạn văn căn đều, giãn dòng thống nhất.
- Bảng có số, tên, tiêu đề cột rõ và đơn vị.
- Hình có số, chú thích và nguồn; ảnh log không cắt mất lệnh/kết quả quan trọng.
- Mã nguồn/lệnh dùng font monospace; che bí mật.
- Tài liệu tham khảo phải có tổ chức/tác giả, tên tài liệu, URL và ngày truy cập nếu phù hợp.

## 6. Quy trình nộp chương và hợp nhất

1. Mỗi thành viên nộp file chương, thư mục hình, bảng kết quả, nguồn và README/minh chứng.
2. Tác giả chương xác nhận phạm vi và số liệu trước khi bàn giao.
3. TV2 kiểm tra cấu trúc, heading, hình/bảng, nguồn và đối chiếu số liệu; đồng thời ghép phần mô tả tích hợp/vận hành trên SUN dựa trên log thật. Nếu thiếu thì ghi issue, không tự bịa.
4. TV2 ghép vào bản master, không thay đổi kết quả chuyên môn TV3/TV4/TV5 khi chưa hỏi tác giả; phần tích hợp trên SUN do TV2 chịu trách nhiệm mô tả và minh chứng.
5. Gửi bản ghép cho cả năm người; mỗi người đọc lại phần của mình trong bản master.
6. TV4 rà phép tính/kết quả Hive; TV3 rà logic Flume/Pig; TV5 rà Airflow/Dashboard; TV1 rà nguồn/dataset; TV2 rà định dạng, tham chiếu chéo và tính nhất quán của lượt tích hợp.
7. TV2 cập nhật mục lục, danh mục hình/bảng, số trang, xuất DOCX/PDF và lưu bản phát hành.

## 7. Kiểm tra chéo trước khi phát hành

- [ ] Tên đề tài, tên thành viên, vai trò và chương đúng.
- [ ] Phạm vi nguồn 36 ZIP và phạm vi Curated/Hive 18 partition được phân biệt rõ.
- [ ] Không có câu khẳng định 36/36 Curated hoặc Airflow full end-to-end.
- [ ] Số liệu TV3/TV4 khớp manifest, quality summary, Hive checks và export counts.
- [ ] Nêu rõ Hive Docker volume local, không gọi là Hive-on-HDFS.
- [ ] Dashboard dùng đúng sáu export hiện có; hai view mở rộng được ghi là chưa có nếu chưa bổ sung.
- [ ] Mọi ảnh/log đều có nguồn, thời gian hoặc run ID; không dùng mock thay cho chạy thật.
- [ ] Airflow retry Flume thật và live E2E chỉ đánh dấu đạt khi có evidence tương ứng.
- [ ] Xác nhận giảng viên về Oozie/Airflow và Sqoop/Java JDBC nếu đề bài bắt buộc công cụ gốc.
- [ ] DOCX/PDF mở được; font, bảng, hình, mục lục và số trang không lỗi.
- [ ] Cả năm thành viên đã đọc và xác nhận bản master.

## 8. Điểm cần xác nhận với giảng viên

Đề bài có thể nêu Oozie trong phần điều phối trong khi nhóm đã triển khai Airflow. Tương tự, nhóm dùng Java JDBC thay Sqoop. TV2 cần lưu xác nhận của giảng viên nếu các công cụ gốc là bắt buộc; báo cáo phải mô tả đúng công cụ thực tế, không ghi đã chạy Sqoop/Oozie khi không có bằng chứng.


## 9. Cập nhật nghiệm thu Dashboard ngày 16/12/2026

TV2 đã chạy bộ kiểm thử Dashboard trên máy SUN với export TV4 thực tế tại `~/bigdata_N05_tv2_full_review/11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z`. Kết quả: **11/11 tests PASS**, tổng thời gian 14,552 giây. Bài test chuyên biệt `test_tv4_full_export_18_partitions_on_all_six_pages` đã đọc export 18 partition và kiểm tra cả sáu trang. Bằng chứng tóm tắt được lưu tại [TV2 Dashboard integration 16/12](../10_Evidence/TV2/dashboard_tv5_integration_20261216.md).

PR #10 đã merge vào `main` (commit `aefa03c5efc289f3a9f3c78d42f42159bec9124a`), gồm ánh xạ tên sáu thông số EPA, làm rõ phạm vi bản đồ, nhãn AQI nội bộ, bảng chất lượng dễ đọc và thông báo Airflow. GitHub Actions run #30 đạt. Kiểm thử tự động không thay thế ảnh chụp/kiểm tra thủ công sau khi cập nhật UI; phần đó còn phải capture trước khi phát hành báo cáo.

Các phần chưa được nghiệm thu vẫn giữ nguyên trạng thái:
- Airflow live end-to-end trên các dịch vụ thật.
- Retry Flume bằng agent thật.
- Publisher local-source copy/checksum thực tế trên SUN (nếu sử dụng publisher để chạy Airflow).
- Hai view mở rộng `dashboard_trend_detail` và `dashboard_aqi_daily` chưa có trong gói handoff TV4 sáu view.


## 10. Chỉ mục báo cáo và trạng thái ghép bản master

- Bộ chương Markdown hiện có Chương 1–9 tại [12_Report/README.md](../12_Report/README.md). Chương 9 đã được bổ sung từ evidence tích hợp TV2 và kết quả Dashboard 11/11 trên export 18 partition.
- TV2 chịu trách nhiệm ghép và rà tính nhất quán; TV1/TV3/TV4/TV5 phải xác nhận phần chuyên môn do mình phụ trách trước khi phát hành.
- Chưa phát hành bản Word/PDF master. Cần capture ảnh Dashboard sau sửa UI, hoàn thiện minh chứng Airflow nếu nhóm thực hiện, rà soát chương, sau đó mới ghép Word/PDF, cập nhật mục lục và danh mục hình/bảng.
