-- Nghiệm thu TV3 -> TV4: 18 partition Hourly (2023-2025 x 6 parameter codes).
-- Chạy sau scripts/run_hive.sh; dữ liệu curated/quality/logs phải được stage trong volume Docker.
-- Không hard-code số dòng từng file: đối chiếu theo quality summary thực tế do TV3 bàn giao.

USE air_quality;

SHOW PARTITIONS stg_curated_hourly;
SHOW PARTITIONS fact_hourly_measurement;

-- 1. Phạm vi: đủ 18 cặp năm / mã thông số, không thiếu hoặc trùng.
SELECT 'quality_scope' AS check_name,
       COUNT(*) AS quality_rows,
       COUNT(DISTINCT CONCAT(CAST(year AS STRING), '-', parameter_code)) AS unique_partitions,
       ASSERT_TRUE(
           COUNT(*) = 18
           AND COUNT(DISTINCT CONCAT(CAST(year AS STRING), '-', parameter_code)) = 18
           AND COUNT(DISTINCT file_name) = 18
           AND COUNT(DISTINCT year) = 3
           AND MIN(year) = 2023 AND MAX(year) = 2025
           AND COUNT(DISTINCT parameter_code) = 6
       ) AS assertion
FROM data_quality_summary;

-- 2. Bảo toàn số dòng đầu vào = hợp lệ + bị loại.
SELECT 'quality_reconciliation' AS check_name,
       SUM(input_rows) AS input_rows,
       SUM(valid_rows) AS valid_rows,
       SUM(reject_rows) AS reject_rows,
       SUM(duplicate_candidates) AS duplicate_candidates,
       ASSERT_TRUE(
           MIN(input_rows) > 0
           AND SUM(input_rows) = SUM(valid_rows) + SUM(reject_rows)
       ) AS assertion
FROM data_quality_summary;

-- 3. Đủ 18 partition có dữ liệu ở staging và fact.
SELECT 'staging_partition_count' AS check_name,
       COUNT(*) AS actual_partitions,
       ASSERT_TRUE(COUNT(*) = 18 AND COUNT(DISTINCT year) = 3) AS assertion
FROM (
    SELECT year, parameter_code
    FROM stg_curated_hourly
    GROUP BY year, parameter_code
) p;

SELECT 'fact_partition_count' AS check_name,
       COUNT(*) AS actual_partitions,
       ASSERT_TRUE(COUNT(*) = 18 AND COUNT(DISTINCT year) = 3 AND MIN(year) = 2023 AND MAX(year) = 2025 AND COUNT(DISTINCT parameter_code) = 6) AS assertion
FROM (
    SELECT year, parameter_code
    FROM fact_hourly_measurement
    GROUP BY year, parameter_code
) p;

-- 4. Đối chiếu từng partition staging với valid_rows trong quality summary.
WITH expected AS (
    SELECT year, parameter_code, SUM(valid_rows) AS expected_rows
    FROM data_quality_summary
    GROUP BY year, parameter_code
),
actual AS (
    SELECT year, parameter_code, COUNT(*) AS actual_rows
    FROM stg_curated_hourly
    GROUP BY year, parameter_code
)
SELECT 'staging_vs_quality' AS check_name,
       COUNT(*) AS mismatched_partitions,
       ASSERT_TRUE(COUNT(*) = 0) AS assertion
FROM expected e
FULL OUTER JOIN actual a
    ON e.year = a.year AND e.parameter_code = a.parameter_code
WHERE e.year IS NULL OR a.year IS NULL OR e.expected_rows <> a.actual_rows;

-- 5. Đối chiếu từng partition fact với valid_rows trong quality summary.
WITH expected AS (
    SELECT year, parameter_code, SUM(valid_rows) AS expected_rows
    FROM data_quality_summary
    GROUP BY year, parameter_code
),
actual AS (
    SELECT year, parameter_code, COUNT(*) AS actual_rows
    FROM fact_hourly_measurement
    GROUP BY year, parameter_code
)
SELECT 'fact_vs_quality' AS check_name,
       COUNT(*) AS mismatched_partitions,
       ASSERT_TRUE(COUNT(*) = 0) AS assertion
FROM expected e
FULL OUTER JOIN actual a
    ON e.year = a.year AND e.parameter_code = a.parameter_code
WHERE e.year IS NULL OR a.year IS NULL OR e.expected_rows <> a.actual_rows;

-- 6. Kiểm tra ép kiểu các trường phân tích bắt buộc, không làm rơi bản ghi.
SELECT 'fact_required_fields' AS check_name,
       COUNT(*) AS fact_rows,
       COUNT(date_local) AS date_local_rows,
       COUNT(date_gmt) AS date_gmt_rows,
       COUNT(sample_measurement) AS measurement_rows,
       ASSERT_TRUE(
           COUNT(*) > 0
           AND COUNT(*) = COUNT(date_local)
           AND COUNT(*) = COUNT(date_gmt)
           AND COUNT(*) = COUNT(sample_measurement)
       ) AS assertion
FROM fact_hourly_measurement;

-- 7. Sáu bộ export Dashboard.
SELECT 'export_kpi' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) = 1) AS assertion
FROM export_dashboard_kpi;

SELECT 'export_station_map' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) > 0 AND COUNT(DISTINCT site_key) = COUNT(*)) AS assertion
FROM export_dashboard_station_map;

WITH f AS (
    SELECT COUNT(sample_measurement) AS expected_samples
    FROM fact_hourly_measurement
),
t AS (
    SELECT COALESCE(SUM(sample_count), 0) AS exported_samples
    FROM export_dashboard_trend
)
SELECT 'export_trend' AS check_name,
       f.expected_samples,
       t.exported_samples,
       ASSERT_TRUE(f.expected_samples = t.exported_samples) AS assertion
FROM f CROSS JOIN t;

SELECT 'export_aqi_events' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) = 14326 AND COUNT(DISTINCT event_id) = COUNT(*)) AS assertion
FROM export_dashboard_aqi_events;

SELECT 'export_data_quality' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(
           COUNT(*) = 18
           AND COUNT(DISTINCT year) = 3
           AND SUM(input_rows) = SUM(valid_rows) + SUM(reject_rows)
       ) AS assertion
FROM export_dashboard_data_quality;

SELECT 'export_pipeline_status' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) > 0) AS assertion
FROM export_dashboard_pipeline_status;

-- Đối chiếu KPI với quality summary nguồn.
WITH q AS (
    SELECT SUM(input_rows) AS input_rows,
           SUM(valid_rows) AS valid_rows,
           SUM(reject_rows) AS reject_rows
    FROM data_quality_summary
),
k AS (
    SELECT COUNT(*) AS kpi_rows,
           MAX(total_input_rows) AS input_rows,
           MAX(total_valid_rows) AS valid_rows,
           MAX(total_reject_rows) AS reject_rows
    FROM export_dashboard_kpi
)
SELECT 'kpi_vs_quality' AS check_name,
       q.input_rows, q.valid_rows, q.reject_rows,
       k.input_rows AS kpi_input_rows,
       k.valid_rows AS kpi_valid_rows,
       k.reject_rows AS kpi_reject_rows,
       ASSERT_TRUE(
           k.kpi_rows = 1
           AND q.input_rows = k.input_rows
           AND q.valid_rows = k.valid_rows
           AND q.reject_rows = k.reject_rows
       ) AS assertion
FROM q CROSS JOIN k;

-- Báo cáo trạng thái log; dùng để kiểm tra JSONL Flume thực tế.
SELECT component, status, COUNT(*) AS event_count
FROM export_dashboard_pipeline_status
GROUP BY component, status
ORDER BY component, status;
