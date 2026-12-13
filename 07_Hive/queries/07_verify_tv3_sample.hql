-- Nghiem thu mau PM2.5 2020 theo 10_Evidence/TV3/HIVE_HANDOFF_TV4.md.
-- Chay sau run_hive.sh. Beeline phai dung khi mot assert_true that bai.
USE air_quality;

SHOW PARTITIONS stg_curated_hourly;
SHOW PARTITIONS fact_hourly_measurement;

SELECT 'tv3_curated' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) = 7528605) AS assertion
FROM stg_curated_hourly
WHERE year = 2020 AND parameter_code = '88101';

SELECT 'hourly_fact' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) = 7528605 AND COUNT(date_local) = COUNT(*)
                   AND COUNT(date_gmt) = COUNT(*) AND COUNT(sample_measurement) = COUNT(*)
                   AND SUM(CASE WHEN state_code RLIKE '^0[0-9]$' THEN 1 ELSE 0 END) > 0) AS assertion
FROM fact_hourly_measurement
WHERE year = 2020 AND parameter_code = '88101';

SELECT state_code, county_code, site_num, poc, parameter_code,
       date_local, sample_measurement, units_of_measure, method_name
FROM fact_hourly_measurement
WHERE year = 2020 AND parameter_code = '88101' AND state_code RLIKE '^0[0-9]$'
LIMIT 10;

SELECT 'dim_site' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) = 20994) AS assertion FROM dim_site;
SELECT 'dim_monitor' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) = 370090) AS assertion FROM dim_monitor;
SELECT 'fact_daily_summary' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) = 1955380) AS assertion FROM fact_daily_summary;
SELECT 'export_aqi_events' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) = 14326 AND COUNT(DISTINCT event_id) = COUNT(*)) AS assertion
FROM export_dashboard_aqi_events;

SELECT 'export_quality' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) = 1 AND MAX(input_rows) = 7528605 AND MAX(valid_rows) = 7528605
                   AND MAX(reject_rows) = 0 AND MAX(duplicate_candidates) = 0) AS assertion
FROM export_dashboard_data_quality
WHERE year = 2020 AND parameter_code = '88101' AND file_name = 'hourly_88101_2020.csv';

SELECT 'export_pipeline_status' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) >= 1) AS assertion
FROM export_dashboard_pipeline_status
WHERE run_id = 'tv3_20261211T181419Z_36053'
  AND job_id = 'tv3_20261211T181419Z_36053_hive_csv_v1_final_success'
  AND component = 'pig' AND status = 'SUCCESS'
  AND input_rows = 7528605 AND output_rows = 7528605 AND reject_rows = 0;

SELECT 'export_trend' AS check_name, SUM(sample_count) AS actual_rows,
       ASSERT_TRUE(SUM(sample_count) = 7528605 AND COUNT(units_of_measure) = COUNT(*)) AS assertion
FROM export_dashboard_trend
WHERE year = 2020 AND parameter_code = '88101';

SELECT 'export_kpi' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) = 1 AND MAX(total_curated_hourly_rows) >= 7528605) AS assertion
FROM export_dashboard_kpi;

SELECT 'export_station_map' AS check_name, COUNT(*) AS actual_rows,
       ASSERT_TRUE(COUNT(*) > 0 AND COUNT(DISTINCT site_key) = COUNT(*)) AS assertion
FROM export_dashboard_station_map;
