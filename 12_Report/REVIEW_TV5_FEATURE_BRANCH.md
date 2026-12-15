> **Tài liệu lịch sử ngày 15/12/2026 — đã được thay thế về trạng thái hiện tại.** Nhận định "chưa merge" và số commit ahead trong tài liệu phản ánh thời điểm rà soát 15/12, không phải trạng thái 16/12. P1 hardening đã được tích hợp vào main. Xem [rà soát hiện hành 16/12](REVIEW_TV5_CURRENT_20261216.md) và [trạng thái P1](../10_Evidence/TV5/P1_HARDENING_STATUS.md).
>
# Rà soát nhánh TV5: Airflow, Dashboard và tích hợp

**Repository:** vdhung204/bigdata_N05  
**Nhánh được rà soát:** feature/tv5-airflow-dashboard  
**Nhánh gốc đối chiếu:** main  
**Ngày rà soát:** 15/12/2026  
**Phương pháp:** đọc diff, mã nguồn, hướng dẫn và minh chứng đã lưu trong repository; không chạy job nặng hoặc tuyên bố đã nghiệm thu end-to-end.

## 1. Kết quả tổng quan

Nhánh TV5 đang đi trước main 5 commit, không bị tụt commit nào và thay đổi 36 tệp. Các thay đổi tập trung vào:

| Khu vực | Số tệp thay đổi | Nội dung |
|---|---:|---|
| 06_Pig | 2 | Bàn giao output Pig cho Hive và hỗ trợ output run riêng |
| 07_Hive | 3 | Hợp đồng Dashboard, truy vấn export chi tiết, cập nhật entrypoint Hive |
| 08_Airflow | 8 | DAG, cấu hình, wrapper, kiểm tra manifest/log và export Dashboard |
| 09_Dashboard | 11 | Ứng dụng Streamlit, đọc CSV/Parquet, sáu trang và kiểm thử |
| 10_Evidence | 9 | Log mô tả, ảnh Dashboard và bằng chứng kiểm tra |
| 11_Results | 1 | Cập nhật bảng kiểm thử tổng hợp |
| 12_Report | 2 | Chương 7 Airflow và Chương 8 Dashboard |

Chưa tìm thấy Pull Request cho nhánh này tại thời điểm rà soát. Nhánh có cấu trúc tương đối đầy đủ: DAG gồm 9 task và 8 quan hệ tuần tự; Dashboard có sáu trang; các export Hive được mở rộng thêm hai bộ dữ liệu chi tiết cho xu hướng giờ/ngày/năm và AQI theo ngày.

## 2. Những phần đã làm tốt

### 2.1. Airflow

- DAG có thứ tự các bước rõ ràng: kiểm tra đầu vào, nạp raw, JDBC, Pig, xác minh log, Hive, xác minh đầu ra và export Dashboard.
- Các task dùng chung AQ_RUN_ID để liên kết log theo một lượt chạy.
- check_inputs.py kiểm tra cấu trúc manifest và xác minh tập log Flume theo run_id, component, file_name và trạng thái SUCCESS.
- Task kiểm tra Flume có retry, phù hợp với đặc tính agent Flume hoạt động độc lập và có độ trễ ghi log.
- Các bước ghi dữ liệu có kiểm tra đầu ra tồn tại trước khi công bố, tránh ghi đè một số vùng dữ liệu đã nghiệm thu.

### 2.2. Dashboard

- Dashboard không đọc trực tiếp 45,91 GB raw mà đọc dữ liệu CSV/Parquet đã export.
- data_access.py giữ các mã định danh dạng chuỗi để tránh mất số 0 đầu.
- Có hỗ trợ Parquet nhiều phần, CSV và ánh xạ schema.
- Sáu trang gồm Tổng quan, Bản đồ trạm, Xu hướng, AQI và sự kiện, Chất lượng dữ liệu và Trạng thái pipeline.
- Có kiểm thử với gói Parquet thật của TV4, kiểm tra số dòng xu hướng, số vị trí trạm, số sự kiện AQI, bộ lọc và tải CSV.
- Hai export bổ sung giúp Dashboard hiển thị xu hướng theo giờ/ngày/năm và AQI theo ngày, không chỉ các đợt AQI.

### 2.3. Minh chứng

Tài liệu TV5 ghi nhận DAG parse thành công, không có lỗi import; kiểm tra manifest và wrapper đạt; Dashboard đã được chạy với dữ liệu TV4; kiểm thử retry được thực hiện trên Airflow. Tài liệu cũng phân biệt một số bài thử mô phỏng với dịch vụ thật. Đây là cách ghi nhận tốt, cần giữ nguyên nguyên tắc không đánh dấu PASS cho phần chưa có log thực tế.

## 3. Các vấn đề cần xử lý trước khi nghiệm thu

| Mức ưu tiên | Vấn đề | Căn cứ trong repository | Việc cần làm |
|---|---|---|---|
| P0 | Chưa có bằng chứng chạy toàn tuyến trên các dịch vụ thật | 10_Evidence/TV5/README.md ghi rõ máy WSL2 kiểm tra không có Java/Hadoop, MySQL, Flume, Pig, Beeline trên PATH; các cổng mặc định đóng. Một số bài kiểm thử dùng HDFS/Beeline mô phỏng và JSONL giả lập. | Chạy trên máy tích hợp có đủ dịch vụ thật; lưu Graph/Grid, log từng task, log Flume, kết quả Hive và thời gian thực thi. |
| P1 | DAG chưa hỗ trợ phạm vi full | DAG chỉ cho phép scope sample hoặc sample_pm. run_step.sh từ chối các bước tích hợp khi scope=full; check_inputs.py chỉ cho phép kiểm tra manifest full. | Nếu đề bài cần điều phối full, phải thiết kế lại luồng theo 36 file, sáu mã thông số và sáu năm, cùng cơ chế kiểm log và kiểm kết quả tương ứng. Nếu full được chạy thủ công ngoài Airflow, phải ghi rõ giới hạn này trong báo cáo và demo. |
| P1 | Hạ tầng và MySQL phải được chuẩn bị trước DAG | README Airflow yêu cầu chuẩn bị Java/Hadoop, MySQL/JDBC, Pig, Flume, Beeline và HiveServer2. DAG có task jdbc_import nhưng task này gọi run_jdbc_logged.sh, không gọi import_mysql.py. | Lập checklist preflight hoặc bổ sung bước kiểm tra trước DAG. Phải nạp MySQL và tạo tài khoản đọc trước khi chạy JDBC. Không đưa lệnh sudo vào task Airflow. |
| P1 | Chưa xác minh retry bằng Flume thật | Minh chứng retry dùng JSONL mô phỏng; README TV5 vẫn liệt kê ca retry với Flume thật là việc còn thiếu. | Tạo một ca retry có kiểm soát trên máy demo: trì hoãn log thật, xác nhận task up_for_retry, cho Flume chuyển log, xác nhận task success và lưu log HDFS. |
| P1 | Token Airflow có thể gửi qua HTTP không mã hóa | 09_Dashboard/airflow_status.py chấp nhận cả http và https, sau đó gửi Authorization: Bearer. | Chỉ cho phép HTTPS khi kết nối qua mạng; ngoại lệ HTTP chỉ dành cho loopback/local development. Không gửi token qua HTTP tới hostname từ xa. |
| P2 | Kiểm tra raw của sample_pm chưa bao phủ PM10 trong verify_outputs.sh | run_step.sh gọi verify_outputs.sh sample cho cả sample và sample_pm. Script verify_outputs.sh sample chỉ kiểm tra tệp PM2.5 mặc định cùng các tệp bổ trợ. bootstrap_data.py có kiểm tra khi nạp PM10 và Hive HQL có kiểm tra fact PM10, nhưng bước xác minh raw cuối chưa thể hiện rõ điều kiện đó. | Bổ sung kiểm tra tệp Hourly PM10 năm 2020 khi scope=sample_pm, gồm tồn tại, kích thước và nếu có thể là checksum. |
| P2 | Xác minh đầu ra HQL còn dùng một số số đếm cố định | validate_sample.hql có các kỳ vọng cố định như 7.528.605 dòng PM2.5, 14.326 đợt AQI và 20.987 vị trí trạm. | Giữ đây là nghiệm thu cho đúng snapshot dữ liệu hiện tại; ghi rõ version/snapshot nguồn. Nếu thay dữ liệu hoặc phạm vi, phải cập nhật tiêu chí thay vì dùng lại các số cũ. |
| P2 | Log Hive của chính lượt chạy chưa được chờ xác nhận trước export Dashboard | run_jdbc_aqi.sh và run_hive.sh ghi event vào local spool; Flume chạy độc lập. DAG xác minh log HDFS trước các task Hive, nhưng không có task xác minh event Hive đã được Flume chuyển lên HDFS sau hive_analysis. | Thêm bước chờ/xác minh log Hive sau phân tích trước export, hoặc mô tả rõ Dashboard snapshot chỉ đảm bảo các event upstream đã có. |
| P2 | Handoff Pig mới fsck curated | publish_hive_handoff.sh xác minh _SUCCESS của curated/reject, kiểm tra file evidence và fsck curated; reject và quality chưa có kiểm tra fsck tương ứng. | Bổ sung kiểm tra tồn tại, dung lượng và fsck cho reject/quality; chỉ công bố bàn giao khi cả ba đầu ra đều đạt. |
| P2 | README tổng thể còn khác với công nghệ thực tế | README.md vẫn mô tả Dashboard dùng Folium và Chương 1 ghi MySQL/Sqoop; mã TV2 dùng Java JDBC, Dashboard hiện dùng PyDeck. | Đồng bộ README và Chương 1 với công cụ thực sự đã triển khai; không ghi Sqoop nếu không có job Sqoop được chạy. |

## 4. Điều kiện tối thiểu để đóng TV5

Nên coi TV5 chỉ hoàn tất sau khi có đủ các điều kiện sau:

1. DAG được nạp trên môi trường tích hợp và không có lỗi import.
2. Các precondition được xác nhận: HDFS, MySQL, tài khoản JDBC, Pig, Flume agent, HiveServer2 và Beeline.
3. Chạy thành công một lượt sample hoặc sample_pm trên dịch vụ thật, không dùng log mô phỏng.
4. Tất cả log HDFS/JDBC/Pig/Hive có đúng run_id; không sử dụng log cũ để chứng minh lượt chạy mới.
5. Hive xác minh được số dòng curated, reject, AQI và các bảng export.
6. Dashboard đọc đúng thư mục export của chính lượt chạy đó; kiểm tra bộ lọc và tải CSV.
7. Thử retry bằng Flume thật và lưu minh chứng.
8. TV3 duyệt các thay đổi trong 06_Pig; TV4 duyệt thay đổi trong 07_Hive; TV5 xác nhận DAG và Dashboard.
9. Giảng viên xác nhận phương án Airflow thay Oozie nếu Oozie là công cụ bắt buộc của đề bài.

## 5. Quyết định đề xuất

**Chưa merge nhánh TV5 vào main tại thời điểm rà soát.** Không phải vì toàn bộ mã nguồn không đạt, mà vì chưa có bằng chứng chạy tích hợp toàn tuyến với dịch vụ thật và còn các điều kiện nghiệm thu nêu trên.

Có thể tiếp tục phát triển Dashboard và DAG trên nhánh hiện tại. Trước khi merge cần có review chéo của TV3/TV4 đối với hai khu vực mã nguồn bị thay đổi, đồng thời bổ sung minh chứng thực nghiệm. Không nên tuyên bố Airflow đã điều phối thành công full 36 tệp; phạm vi hiện được cấu hình là sample và sample_pm.

## 6. Nguồn nội bộ đã rà soát

- [So sánh nhánh TV5 với main](https://github.com/vdhung204/bigdata_N05/compare/main...feature/tv5-airflow-dashboard)
- [DAG Airflow](../08_Airflow/dags/epa_air_quality_pipeline.py)
- [Wrapper điều phối](../08_Airflow/scripts/run_step.sh)
- [Kiểm tra manifest và log](../08_Airflow/scripts/check_inputs.py)
- [Xác minh kết quả mẫu](../08_Airflow/scripts/validate_sample.hql)
- [Entry point Hive](../07_Hive/scripts/run_hive.sh)
- [Truy vấn export chi tiết](../07_Hive/queries/09_dashboard_details.hql)
- [Dashboard](../09_Dashboard/README.md)
- [Kiểm thử Dashboard](../09_Dashboard/tests/test_dashboard.py)
- [Minh chứng TV5](../10_Evidence/TV5/README.md)
- [Bảng kiểm thử tổng hợp](../11_Results/bang_kiem_thu_tong_hop.md)
