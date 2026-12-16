> **Cập nhật trạng thái 16/12/2026:** Các số liệu trong phần 8.4 cũ là minh chứng lịch sử của gói mẫu PM2.5 2020 và các ca PM10/Daily AQI ngày 13/12. Với export TV4 mới gồm 18 partition 2023–2025, TV2 đã chạy bộ kiểm thử Dashboard trên SUN và đạt **11/11 tests PASS**, bao gồm test đọc export thật và render cả sáu trang. PR #10 cập nhật giao diện đã merge vào `main`. Ảnh giao diện gửi trước khi sửa UI không được coi là ảnh nghiệm thu sau sửa; cần capture lại sáu trang và kiểm tra filter/CSV cuối cùng.
>
# Chương 8 Thiết kế, xây dựng và hướng dẫn Dashboard

*TV5 phụ trách mã nguồn Dashboard; TV2 tích hợp và kiểm thử trên SUN. Chương phân biệt kết quả mẫu ngày 13/12 và kết quả nghiệm thu 18 partition ngày 16/12/2026.*

## 8.1 Nguồn dữ liệu

Dashboard dùng Streamlit, Plotly và PyDeck. Ứng dụng đọc các bảng tổng hợp từ Hive dưới dạng CSV hoặc Parquet. Toàn bộ file của một phiên xem thuộc cùng thư mục export. Mã bang, hạt, trạm, thông số và POC được xuất dạng chuỗi. Bộ lọc áp dụng trên các trường có trong export tương ứng. [Hợp đồng dữ liệu](../00_Docs/DATA_CONTRACT.md) · [Cấu trúc export và hướng dẫn sử dụng](../09_Dashboard/README.md)

## 8.2 Các trang

| Trang | Nội dung và thao tác |
|---|---|
| Tổng quan | Quy mô dữ liệu, khoảng thời gian, chất lượng và xu hướng tháng khi có dữ liệu tương ứng. |
| Bản đồ trạm | Điểm trạm theo tọa độ, xem mã hoặc tên trạm và lọc bang/hạt. |
| Xu hướng | Chọn kỳ giờ/ngày/tháng/năm theo dữ liệu đã xuất. Chọn thông số, đơn vị, múi giờ và thống kê. Xem số mẫu trong biểu đồ và tải CSV theo bộ lọc. |
| AQI và sự kiện | Tra cứu chỉ số hạt/ngày và các đợt cần chú ý. Sự kiện có ngày bắt đầu, ngày kết thúc, số ngày và AQI lớn nhất. Tải CSV theo bộ lọc. |
| Chất lượng dữ liệu | Xem phạm vi kiểm định và thống kê missing, qualifier, reject và bản ghi nghi trùng do pipeline bàn giao. |
| Trạng thái pipeline | Hiển thị trạng thái DAG/task từ REST API Airflow khi cấu hình kết nối; tra cứu sự kiện và trích đoạn log từ snapshot Hive độc lập. |

## 8.3 Các quy tắc đọc kết quả

Export hourly mẫu bao phủ PM2.5 năm 2020 và dùng tháng địa phương của trạm. Biểu đồ tách mã thông số, đơn vị đo và múi giờ. Khi người dùng chọn nhiều hạt, trung bình tháng được tính theo số mẫu của từng hạt. Bảng và CSV giữ kết quả gốc ở cấp hạt/tháng. Bản đồ dùng danh mục JDBC. Trang AQI dùng các đợt theo hạt từ dữ liệu ngày giai đoạn 2020–2025. `peak_defining_site` là trạm xác định AQI tại ngày đạt đỉnh của đợt.

## 8.4 Kiểm thử và demo

Đã kiểm tra cả sáu trang với gói Parquet TV4. Tổng quan có 673 trạm có dữ liệu hourly và 7.528.605 dòng hợp lệ. Bản đồ nạp đủ 20.987 vị trí từ chín phần Parquet. Số mẫu cộng từ 5.484 dòng xu hướng khớp 7.528.605. CSV tải từ trình duyệt có 5.484 dòng xu hướng và 14.326 đợt AQI khi giữ bộ lọc mặc định. Báo cáo chất lượng có 0 reject. Trang pipeline hiện sự kiện Pig `SUCCESS` từ lượt bàn giao của TV3. [Ảnh và kết quả kiểm thử](../10_Evidence/TV5/README.md) · [Số dòng export của TV4](../10_Evidence/TV4/tv3_sample_20261213T081241Z/export_counts.tsv)

Hai export mới bổ sung xu hướng giờ/ngày/năm và AQI theo ngày. Đã chạy riêng phần xuất dữ liệu trên Hive 4.0.1 Docker với Hourly PM2.5 và PM10 tại Alabama năm 2020, cùng Daily AQI 2020–2025. Trang pipeline có khu vực đọc trạng thái DAG và task instance từ REST API của Airflow khi được cấu hình. Khu vực log Hive vẫn hiển thị dữ liệu do TV4 xuất. [Minh chứng kiểm thử bổ sung](../10_Evidence/TV5/README.md#kiểm-tra-các-tính-năng-bổ-sung-ngày-13122026)

Phần trình bày có hai slide. Slide đầu trình bày chuỗi task và minh chứng run/retry. Slide thứ hai minh họa khi nào dùng từng trang Dashboard và số liệu được lấy từ đâu. Trong demo hiện hành, mở lượt nghiệm thu 18 partition trong Airflow, xem log kiểm định và summary, mở đúng thư mục kết quả trên Dashboard, lọc một thông số ở trang Xu hướng rồi tải CSV. Tiếp theo chọn một hạt ở trang AQI và kiểm tra phạm vi ở trang Chất lượng dữ liệu.


## 8.5 Phạm vi export hiện hành ngày 16/12/2026

Run TV4 20261215T162455Z bàn giao sáu view cốt lõi cho 18 partition 2023–2025. Hai view dashboard_trend_detail và dashboard_aqi_daily không nằm trong gói export này; các ca kiểm thử mở rộng trước đó không được coi là bằng chứng hai view đã có trong handoff mới. Khi chạy demo trên export 18 partition, Dashboard phải hiển thị trạng thái chưa có dữ liệu cho phần mở rộng nếu chưa nhận được hai view đó. Việc kiểm thử tự động sáu trang trên export mới đã hoàn tất ngày 16/12/2026 với 11/11 tests PASS trên SUN; phần ảnh chụp/kiểm tra thủ công sau sửa giao diện còn cần lưu.


## 8.6. Kiểm thử Dashboard trên export 18 partition ngày 16/12/2026

TV2 là người trực tiếp triển khai và chạy Dashboard trên máy SUN; TV5 phụ trách mã nguồn ứng dụng và phối hợp sửa lỗi. Export được đọc trực tiếp từ workspace TV2, không copy hoặc biến đổi dữ liệu nguồn:

`~/bigdata_N05_tv2_full_review/11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z`

Lệnh kiểm thử được chạy trong virtual environment riêng của Dashboard:

~~~bash
export AQ_DASHBOARD_DATA_DIR="$HOME/bigdata_N05_tv2_full_review/11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z"
export AQ_DASHBOARD_FULL_EXPORT_DIR="$AQ_DASHBOARD_DATA_DIR"
python -m unittest discover -s tests -v
~~~

Kết quả trên SUN: **Ran 11 tests in 14.552s — OK**. Trong đó có bài kiểm thử chuyên biệt `test_tv4_full_export_18_partitions_on_all_six_pages`, xác nhận ứng dụng đọc export TV4 thực tế và chạy luồng hiển thị của sáu trang. Các kiểm tra tổng hợp đối chiếu 18 quality rows, 89.363.969 input/valid rows và 14.326 AQI events. Thư mục export tồn tại, dung lượng hiển thị 3,6 MB; lệnh kiểm kê ở độ sâu hai thư mục trả về 28 tệp/entry. Export counts của TV4 ghi nhận 14 Parquet part files, trong đó bản đồ trạm có 9 part.

| Nội dung | Kết quả |
|---|---|
| Dashboard unit/integration tests | 11/11 PASS |
| TV4 export scope | 18 partition, 2023–2025, 6 mã EPA |
| Quality summary | 18 dòng |
| Hourly input/valid | 89.363.969 / 89.363.969 |
| Reject / duplicate candidates | 0 / 0 |
| AQI events | 14.326 |
| Dashboard views cốt lõi | 6 |
| Parquet part files | 14 |

PR #10 đã merge vào `main` bằng commit `aefa03c5efc289f3a9f3c78d42f42159bec9124a`. Thay đổi giao diện gồm ánh xạ tên sáu thông số EPA, bộ lọc bản đồ theo monitor, nhãn mức AQI nội bộ, bảng chất lượng dễ đọc và thông báo phân biệt Airflow live với snapshot Hive. GitHub Actions run #30 đạt kiểm tra tĩnh/unit của workflow. Bộ 11 test Dashboard là kết quả chạy thực tế trên SUN; workflow GitHub hiện không chạy thay thế bộ 11 test này.

**Giới hạn:** 11/11 test không tự chứng minh Airflow hoạt động. Lượt nghiệm thu chỉ đọc Airflow sau đó đã SUCCESS, nhưng không phải lượt chạy ETL toàn tuyến. Gói TV4 chỉ có sáu view cốt lõi; `dashboard_trend_detail` và `dashboard_aqi_daily` chưa có trong handoff hiện hành. Ảnh chụp sáu trang trước khi sửa UI chỉ là minh chứng quan sát phiên bản trước; cần chụp lại sau khi mở `main` mới và kiểm tra thao tác tải CSV trước khi phát hành báo cáo.

## 8.7. Kết quả đối chiếu Dashboard trong lượt Airflow cuối

Ngày 16/12/2026, task `validate_dashboard_parquet_6` của DAG chính kiểm định sáu view hiện hành bằng PyArrow và các truy vấn Hive. Kết quả:

| View | Số tệp | Số dòng Parquet | Số dòng Hive |
|---|---:|---:|---:|
| dashboard_kpi | 1 | 1 | 1 |
| dashboard_station_map | 9 | 20.987 | 20.987 |
| dashboard_trend | 1 | 76.336 | 76.336 |
| dashboard_aqi_events | 1 | 14.326 | 14.326 |
| dashboard_data_quality | 1 | 18 | 18 |
| dashboard_pipeline_status | 1 | 37 | 37 |

KPI ghi nhận 20.994 trạm trong danh mục, 1.969 trạm có Hourly, 89.363.969 dòng Hourly hợp lệ, sáu thông số và 1.955.380 dòng Daily AQI. Hourly thuộc giai đoạn 2023–2025, Daily AQI thuộc 2020–2025. Hai chỉ tiêu trạm trong danh mục và số vị trí trên bản đồ không đồng nhất; không tự suy diễn nguyên nhân chênh lệch bảy trạm nếu chưa kiểm tra dữ liệu nguồn.

Bảng trạng thái pipeline chứa 36 sự kiện Pig SUCCESS và một sự kiện Flume SUCCESS từ Hive. Đây là số sự kiện log, không phải 36 partition Curated đã nghiệm thu. Trạng thái Airflow lấy từ API là lớp thông tin riêng: lượt chạy `manual__tv5_final_acceptance_20261216T044502Z` có 5/5 task SUCCESS. Cần kiểm tra trực tiếp trên trình duyệt rằng ứng dụng lấy đúng lượt chạy này, không mặc định suy ra từ kết quả CLI.

Sáu mã thông số được hiển thị bằng tên CO, SO₂, NO₂, O₃, PM10 và PM2.5 kèm mã EPA để dễ đọc, trong khi giá trị mã gốc vẫn dùng khi lọc. Không thay đổi nội dung Parquet để sửa nhãn giao diện.

Validator lưu chênh lệch kích thước byte so với manifest gốc và bắt buộc đối chiếu số file, cấu trúc cột, số dòng, tính duy nhất của khóa trạm và nhóm trạng thái log. Đây là kiểm định cấu trúc và số liệu tổng hợp, không khẳng định mọi ô dữ liệu của sáu bảng đã được so sánh. Chi tiết sai lệch trình bày tại Chương 9.

**Minh chứng:** [Dashboard validation JSON](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/dashboard.json), [summary Airflow](../10_Evidence/TV5/airflow_validation/manual__tv5_final_acceptance_20261216T044502Z/summary.md). Ảnh sáu trang sau sửa và thao tác CSV cuối vẫn cần thu thập khi chuẩn bị bản tổng hợp.
