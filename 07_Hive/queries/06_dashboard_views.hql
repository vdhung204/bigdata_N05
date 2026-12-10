-- =============================================================================
-- Big Data N05 - 6 Dashboard Views & Export Parquet cho TV5 (TV4)
-- Duong dan export chuan: /air_quality/output/dashboard/<view>/
-- TV5 chi doc export nay, khong quet raw 45,91 GB.
-- =============================================================================

USE air_quality;

-- -----------------------------------------------------------------------------
-- View 1: dashboard_kpi (Trang Tong quan)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW dashboard_kpi AS
SELECT
    (SELECT COUNT(DISTINCT CONCAT(state_code, '-', county_code, '-', site_num)) FROM dim_site) AS total_catalog_sites,
    (SELECT COUNT(DISTINCT CONCAT(state_code, '-', county_code, '-', site_num)) FROM fact_hourly_measurement) AS active_hourly_sites,
    (SELECT COUNT(*) FROM fact_hourly_measurement) AS total_curated_hourly_rows,
    (SELECT COUNT(*) FROM fact_daily_summary) AS total_daily_aqi_rows,
    (SELECT COUNT(DISTINCT parameter_code) FROM fact_hourly_measurement) AS active_parameter_count,
    (SELECT MIN(date_local) FROM fact_hourly_measurement) AS hourly_date_min,
    (SELECT MAX(date_local) FROM fact_hourly_measurement) AS hourly_date_max,
    (SELECT MIN(aqi_date) FROM fact_daily_summary) AS aqi_date_min,
    (SELECT MAX(aqi_date) FROM fact_daily_summary) AS aqi_date_max,
    (SELECT SUM(input_rows) FROM data_quality_summary) AS total_input_rows,
    (SELECT SUM(valid_rows) FROM data_quality_summary) AS total_valid_rows,
    (SELECT SUM(reject_rows) FROM data_quality_summary) AS total_reject_rows,
    (SELECT ROUND(100.0 * SUM(valid_rows) / NULLIF(SUM(input_rows), 0), 4) FROM data_quality_summary) AS overall_valid_rate_pct;

-- -----------------------------------------------------------------------------
-- View 2: dashboard_station_map (Trang Ban do tram - CHAY DUOC NGAY TU JDBC)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW dashboard_station_map AS
SELECT
    s.state_code,
    s.county_code,
    s.site_num,
    CONCAT(s.state_code, '-', s.county_code, '-', s.site_num) AS site_key,
    s.local_site_name,
    s.state_name,
    s.county_name,
    s.city_name,
    s.latitude,
    s.longitude,
    s.datum,
    s.elevation,
    s.land_use,
    s.location_setting,
    s.site_established_date,
    s.site_closed_date,
    COUNT(DISTINCT CASE
        WHEN m.parameter_code IN ('44201', '42401', '42101', '42602', '88101', '81102')
        THEN CONCAT(m.parameter_code, '-', m.poc)
    END) AS scope_monitor_count,
    CONCAT_WS(',', SORT_ARRAY(COLLECT_SET(
        CASE
            WHEN m.parameter_code IN ('44201', '42401', '42101', '42602', '88101', '81102')
            THEN m.parameter_code
        END
    ))) AS scope_parameter_codes
FROM dim_site s
LEFT JOIN dim_monitor m
    ON s.state_code = m.state_code
   AND s.county_code = m.county_code
   AND s.site_num = m.site_num
WHERE s.latitude IS NOT NULL
  AND s.longitude IS NOT NULL
GROUP BY
    s.state_code,
    s.county_code,
    s.site_num,
    s.local_site_name,
    s.state_name,
    s.county_name,
    s.city_name,
    s.latitude,
    s.longitude,
    s.datum,
    s.elevation,
    s.land_use,
    s.location_setting,
    s.site_established_date,
    s.site_closed_date;

-- -----------------------------------------------------------------------------
-- View 3: dashboard_trend (Trang Xu huong - doc tu agg_monthly_by_area)
-- Khong tron don vi (luon tach theo parameter_code + units_of_measure).
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW dashboard_trend AS
SELECT
    year,
    year_month,
    parameter_code,
    parameter_name,
    units_of_measure,
    state_code,
    state_name,
    county_code,
    county_name,
    active_sites,
    sample_count,
    mean_measurement,
    min_measurement,
    max_measurement
FROM agg_monthly_by_area;

-- -----------------------------------------------------------------------------
-- View 4: dashboard_aqi_events (Trang AQI va su kien - CHAY DUOC NGAY TU JDBC)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW dashboard_aqi_events AS
SELECT
    event_id,
    state_code,
    state_name,
    county_code,
    county_name,
    date_start,
    date_end,
    YEAR(date_start) AS start_year,
    duration_days,
    max_aqi,
    avg_aqi,
    max_category,
    days_101_150,
    days_151_200,
    days_over_200,
    severity_band,
    peak_date,
    peak_defining_parameter,
    peak_defining_site
FROM aqi_attention_events;

-- -----------------------------------------------------------------------------
-- View 5: dashboard_data_quality (Trang Chat luong du lieu)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW dashboard_data_quality AS
SELECT
    file_name,
    year,
    parameter_code,
    input_rows,
    valid_rows,
    reject_rows,
    valid_rate_pct,
    duplicate_candidates,
    missing_by_column,
    qualifier_counts
FROM data_quality_summary;

-- -----------------------------------------------------------------------------
-- View 6: dashboard_pipeline_status (Trang Trang thai pipeline - tu Flume logs)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW dashboard_pipeline_status AS
SELECT
    get_json_object(raw_line, '$.timestamp') AS event_timestamp,
    get_json_object(raw_line, '$.run_id') AS run_id,
    get_json_object(raw_line, '$.job_id') AS job_id,
    get_json_object(raw_line, '$.component') AS component,
    get_json_object(raw_line, '$.file_name') AS file_name,
    get_json_object(raw_line, '$.status') AS status,
    CAST(get_json_object(raw_line, '$.input_rows') AS BIGINT) AS input_rows,
    CAST(get_json_object(raw_line, '$.output_rows') AS BIGINT) AS output_rows,
    CAST(get_json_object(raw_line, '$.reject_rows') AS BIGINT) AS reject_rows,
    get_json_object(raw_line, '$.message') AS message
FROM stg_flume_logs
WHERE raw_line LIKE '{%'
  AND get_json_object(raw_line, '$.run_id') IS NOT NULL;

-- =============================================================================
-- EXPORT PARQUET RA /air_quality/output/dashboard/<view>/ CHO TV5
-- =============================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS export_dashboard_kpi (
    total_catalog_sites BIGINT,
    active_hourly_sites BIGINT,
    total_curated_hourly_rows BIGINT,
    total_daily_aqi_rows BIGINT,
    active_parameter_count BIGINT,
    hourly_date_min DATE,
    hourly_date_max DATE,
    aqi_date_min DATE,
    aqi_date_max DATE,
    total_input_rows BIGINT,
    total_valid_rows BIGINT,
    total_reject_rows BIGINT,
    overall_valid_rate_pct DOUBLE
)
STORED AS PARQUET
LOCATION '/air_quality/output/dashboard/dashboard_kpi';

CREATE EXTERNAL TABLE IF NOT EXISTS export_dashboard_station_map (
    state_code STRING,
    county_code STRING,
    site_num STRING,
    site_key STRING,
    local_site_name STRING,
    state_name STRING,
    county_name STRING,
    city_name STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    datum STRING,
    elevation DOUBLE,
    land_use STRING,
    location_setting STRING,
    site_established_date DATE,
    site_closed_date DATE,
    scope_monitor_count BIGINT,
    scope_parameter_codes STRING
)
STORED AS PARQUET
LOCATION '/air_quality/output/dashboard/dashboard_station_map';

CREATE EXTERNAL TABLE IF NOT EXISTS export_dashboard_trend (
    year INT,
    year_month STRING,
    parameter_code STRING,
    parameter_name STRING,
    units_of_measure STRING,
    state_code STRING,
    state_name STRING,
    county_code STRING,
    county_name STRING,
    active_sites BIGINT,
    sample_count BIGINT,
    mean_measurement DOUBLE,
    min_measurement DOUBLE,
    max_measurement DOUBLE
)
STORED AS PARQUET
LOCATION '/air_quality/output/dashboard/dashboard_trend';

CREATE EXTERNAL TABLE IF NOT EXISTS export_dashboard_aqi_events (
    event_id STRING,
    state_code STRING,
    state_name STRING,
    county_code STRING,
    county_name STRING,
    date_start DATE,
    date_end DATE,
    start_year INT,
    duration_days INT,
    max_aqi INT,
    avg_aqi DOUBLE,
    max_category STRING,
    days_101_150 INT,
    days_151_200 INT,
    days_over_200 INT,
    severity_band STRING,
    peak_date DATE,
    peak_defining_parameter STRING,
    peak_defining_site STRING
)
STORED AS PARQUET
LOCATION '/air_quality/output/dashboard/dashboard_aqi_events';

CREATE EXTERNAL TABLE IF NOT EXISTS export_dashboard_data_quality (
    file_name STRING,
    year INT,
    parameter_code STRING,
    input_rows BIGINT,
    valid_rows BIGINT,
    reject_rows BIGINT,
    valid_rate_pct DOUBLE,
    duplicate_candidates BIGINT,
    missing_by_column STRING,
    qualifier_counts STRING
)
STORED AS PARQUET
LOCATION '/air_quality/output/dashboard/dashboard_data_quality';

CREATE EXTERNAL TABLE IF NOT EXISTS export_dashboard_pipeline_status (
    event_timestamp STRING,
    run_id STRING,
    job_id STRING,
    component STRING,
    file_name STRING,
    status STRING,
    input_rows BIGINT,
    output_rows BIGINT,
    reject_rows BIGINT,
    message STRING
)
STORED AS PARQUET
LOCATION '/air_quality/output/dashboard/dashboard_pipeline_status';

INSERT OVERWRITE TABLE export_dashboard_kpi SELECT * FROM dashboard_kpi;
INSERT OVERWRITE TABLE export_dashboard_station_map SELECT * FROM dashboard_station_map;
INSERT OVERWRITE TABLE export_dashboard_trend SELECT * FROM dashboard_trend;
INSERT OVERWRITE TABLE export_dashboard_aqi_events SELECT * FROM dashboard_aqi_events;
INSERT OVERWRITE TABLE export_dashboard_data_quality SELECT * FROM dashboard_data_quality;
INSERT OVERWRITE TABLE export_dashboard_pipeline_status SELECT * FROM dashboard_pipeline_status;
