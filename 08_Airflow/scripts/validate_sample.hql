USE air_quality;

SELECT 'hourly_fact', COUNT(*), ASSERT_TRUE(
    COUNT(*) = 7528605 AND COUNT(date_local) = COUNT(*)
    AND COUNT(sample_measurement) = COUNT(*)
    AND COUNT(units_of_measure) = COUNT(*))
FROM fact_hourly_measurement
WHERE year = 2020 AND parameter_code = '88101';

SELECT 'export_kpi', actual.total_rows, ASSERT_TRUE(
    kpi.rows_count = 1 AND kpi.curated_rows = actual.total_rows)
FROM (SELECT COUNT(*) AS rows_count, MAX(total_curated_hourly_rows) AS curated_rows
      FROM export_dashboard_kpi) kpi
CROSS JOIN (SELECT COUNT(*) AS total_rows FROM fact_hourly_measurement) actual;

SELECT 'export_trend', SUM(sample_count), ASSERT_TRUE(
    SUM(sample_count) = 7528605 AND COUNT(units_of_measure) = COUNT(*))
FROM export_dashboard_trend
WHERE year = 2020 AND parameter_code = '88101';

SELECT 'export_trend_detail', ASSERT_TRUE(
    SUM(CASE WHEN granularity = 'hour' THEN sample_count ELSE 0 END) = 7528605
    AND SUM(CASE WHEN granularity = 'day' THEN sample_count ELSE 0 END) = 7528605
    AND SUM(CASE WHEN granularity = 'year' THEN sample_count ELSE 0 END) = 7528605)
FROM export_dashboard_trend_detail
WHERE year = 2020 AND parameter_code = '88101';

SELECT 'export_aqi_daily', COUNT(*), ASSERT_TRUE(COUNT(*) = 1955380)
FROM export_dashboard_aqi_daily;

SELECT 'export_pm10', fact.samples, ASSERT_TRUE(
    '${hivevar:n05_scope}' <> 'sample_pm'
    OR (fact.samples > 0 AND fact.samples = monthly.samples AND fact.samples = details.hour_samples
        AND fact.samples = details.day_samples AND fact.samples = details.year_samples
        AND fact.samples = quality.samples))
FROM (SELECT COUNT(*) AS samples FROM fact_hourly_measurement
      WHERE year = 2020 AND parameter_code = '81102') fact
CROSS JOIN (SELECT COALESCE(SUM(sample_count), 0) AS samples FROM export_dashboard_trend
            WHERE year = 2020 AND parameter_code = '81102') monthly
CROSS JOIN (
    SELECT COALESCE(SUM(CASE WHEN granularity = 'hour' THEN sample_count END), 0) AS hour_samples,
           COALESCE(SUM(CASE WHEN granularity = 'day' THEN sample_count END), 0) AS day_samples,
           COALESCE(SUM(CASE WHEN granularity = 'year' THEN sample_count END), 0) AS year_samples
    FROM export_dashboard_trend_detail WHERE year = 2020 AND parameter_code = '81102'
) details
CROSS JOIN (SELECT COALESCE(SUM(valid_rows), 0) AS samples FROM export_dashboard_data_quality
            WHERE year = 2020 AND parameter_code = '81102') quality;

SELECT 'export_quality', MAX(input_rows), ASSERT_TRUE(
    COUNT(*) = 1 AND MAX(input_rows) = 7528605
    AND MAX(valid_rows) = 7528605 AND MAX(reject_rows) = 0)
FROM export_dashboard_data_quality
WHERE year = 2020 AND parameter_code = '88101'
  AND file_name = 'hourly_88101_2020.csv';

SELECT 'export_current_run_logs', COUNT(*), ASSERT_TRUE(
    SUM(CASE WHEN component = 'hdfs' THEN 1 ELSE 0 END) >= 9
    AND SUM(CASE WHEN component = 'jdbc' THEN 1 ELSE 0 END) >= 1
    AND SUM(CASE WHEN component = 'pig' AND input_rows = 7528605
                 AND output_rows = 7528605 AND reject_rows = 0 THEN 1 ELSE 0 END) >= 1)
FROM export_dashboard_pipeline_status
WHERE run_id = '${hivevar:n05_sample_run}' AND status = 'SUCCESS';

SELECT 'export_aqi_events', COUNT(*), ASSERT_TRUE(
    COUNT(*) = 14326 AND COUNT(DISTINCT event_id) = COUNT(*))
FROM export_dashboard_aqi_events;

SELECT 'export_station_map', COUNT(*), ASSERT_TRUE(
    COUNT(*) = 20987 AND COUNT(DISTINCT site_key) = COUNT(*))
FROM export_dashboard_station_map;
