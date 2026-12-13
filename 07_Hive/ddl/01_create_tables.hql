-- =============================================================================
-- Big Data N05 - Hive DDL (TV4)
-- Bam sat 00_Docs/DATA_CONTRACT.md (v1.0)
-- Ho tro chay ngay phan JDBC/Daily AQI (TV2) va san sang tich hop Curated/Pig/Flume (TV3).
-- =============================================================================

CREATE DATABASE IF NOT EXISTS air_quality
COMMENT 'EPA AQS Air Quality Data Warehouse 2020-2025 (Nhom 05)';

USE air_quality;

-- =============================================================================
-- PHAN 1: STAGING CHO 3 FILE JDBC TU TV2 (/air_quality/jdbc/)
-- Doc toan bo dang STRING bang OpenCSVSerde de xu ly quote va dau phay trong text,
-- sau do ep kieu an toan bang NULLIF(TRIM(...), '') khi nap bang chinh.
-- =============================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS stg_aqs_sites (
    state_code STRING,
    county_code STRING,
    site_number STRING,
    latitude STRING,
    longitude STRING,
    datum STRING,
    elevation STRING,
    land_use STRING,
    location_setting STRING,
    site_established_date STRING,
    site_closed_date STRING,
    met_site_state_code STRING,
    met_site_county_code STRING,
    met_site_site_number STRING,
    met_site_type STRING,
    met_site_distance STRING,
    met_site_direction STRING,
    gmt_offset STRING,
    owning_agency STRING,
    local_site_name STRING,
    address STRING,
    zip_code STRING,
    state_name STRING,
    county_name STRING,
    city_name STRING,
    cbsa_name STRING,
    tribe_name STRING,
    extraction_date STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar" = "\"",
    "escapeChar" = "\\"
)
STORED AS TEXTFILE
LOCATION '/air_quality/jdbc_staging/aqs_sites'
TBLPROPERTIES ("skip.header.line.count" = "1");

-- Luu y: HDFS path chuan cua TV2 dat ca 3 file chung trong /air_quality/jdbc/.
-- Trong Hive, EXTERNAL TABLE LOCATION tro toi mot thu muc, khong tro toi 1 file don le.
-- Do do script runner (run_jdbc_aqi.sh / run_hive.sh) se dam bao moi file nam trong thu muc staging rieng
-- hoac dat symlink/copy an toan trong /air_quality/jdbc_staging/<table_name>/ tu /air_quality/jdbc/<table>.csv
-- ma khong lam thay doi /air_quality/jdbc/*.csv goc.

CREATE EXTERNAL TABLE IF NOT EXISTS stg_aqs_monitors (
    state_code STRING,
    county_code STRING,
    site_number STRING,
    parameter_code STRING,
    parameter_name STRING,
    poc STRING,
    latitude STRING,
    longitude STRING,
    datum STRING,
    first_year_of_data STRING,
    last_sample_date STRING,
    monitor_type STRING,
    networks STRING,
    reporting_agency STRING,
    pqao STRING,
    collecting_agency STRING,
    exclusions STRING,
    monitoring_objective STRING,
    last_method_code STRING,
    last_method STRING,
    measurement_scale STRING,
    measurement_scale_definition STRING,
    naaqs_primary_monitor STRING,
    qa_primary_monitor STRING,
    local_site_name STRING,
    address STRING,
    state_name STRING,
    county_name STRING,
    city_name STRING,
    cbsa_name STRING,
    tribe_name STRING,
    extraction_date STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar" = "\"",
    "escapeChar" = "\\"
)
STORED AS TEXTFILE
LOCATION '/air_quality/jdbc_staging/aqs_monitors'
TBLPROPERTIES ("skip.header.line.count" = "1");

CREATE EXTERNAL TABLE IF NOT EXISTS stg_daily_aqi_by_county (
    state_name STRING,
    county_name STRING,
    state_code STRING,
    county_code STRING,
    aqi_date STRING,
    aqi STRING,
    category STRING,
    defining_parameter STRING,
    defining_site STRING,
    number_of_sites_reporting STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar" = "\"",
    "escapeChar" = "\\"
)
STORED AS TEXTFILE
LOCATION '/air_quality/jdbc_staging/daily_aqi_by_county'
TBLPROPERTIES ("skip.header.line.count" = "1");

-- =============================================================================
-- PHAN 2: DIMENSION VA DAILY FACT TU JDBC (CHAY DUOC NGAY)
-- Giu ma dinh danh dang STRING (state_code, county_code, site_num, parameter_code, poc).
-- Anh xa site_number -> site_num theo DATA_CONTRACT.md.
-- =============================================================================

CREATE TABLE IF NOT EXISTS dim_site (
    state_code STRING,
    county_code STRING,
    site_num STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    datum STRING,
    elevation DOUBLE,
    land_use STRING,
    location_setting STRING,
    site_established_date DATE,
    site_closed_date DATE,
    met_site_state_code STRING,
    met_site_county_code STRING,
    met_site_site_num STRING,
    met_site_type STRING,
    met_site_distance DOUBLE,
    met_site_direction STRING,
    gmt_offset DOUBLE,
    owning_agency STRING,
    local_site_name STRING,
    address STRING,
    zip_code STRING,
    state_name STRING,
    county_name STRING,
    city_name STRING,
    cbsa_name STRING,
    tribe_name STRING,
    extraction_date DATE
)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS dim_monitor (
    state_code STRING,
    county_code STRING,
    site_num STRING,
    parameter_code STRING,
    parameter_name STRING,
    poc STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    datum STRING,
    first_year_of_data INT,
    last_sample_date DATE,
    monitor_type STRING,
    networks STRING,
    reporting_agency STRING,
    pqao STRING,
    collecting_agency STRING,
    exclusions STRING,
    monitoring_objective STRING,
    last_method_code STRING,
    last_method STRING,
    measurement_scale STRING,
    measurement_scale_definition STRING,
    naaqs_primary_monitor STRING,
    qa_primary_monitor STRING,
    local_site_name STRING,
    address STRING,
    state_name STRING,
    county_name STRING,
    city_name STRING,
    cbsa_name STRING,
    tribe_name STRING,
    extraction_date DATE
)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS fact_daily_summary (
    state_name STRING,
    county_name STRING,
    state_code STRING,
    county_code STRING,
    aqi_date DATE,
    aqi INT,
    category STRING,
    defining_parameter STRING,
    defining_site STRING,
    number_of_sites_reporting INT
)
STORED AS PARQUET;

-- =============================================================================
-- PHAN 3: STAGING CHO CURATED HOURLY, PIG QUALITY VA FLUME LOGS (CHO TV3)
-- Mac dinh CSV UTF-8 co header; neu TV3 chon PARQUET, doi ROW FORMAT/STORED AS tuong ung.
-- Partition column (year, parameter_code) khong khai bao trung trong danh sach cot du lieu.
-- =============================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS stg_curated_hourly (
    state_code STRING,
    county_code STRING,
    site_num STRING,
    poc STRING,
    latitude STRING,
    longitude STRING,
    datum STRING,
    parameter_name STRING,
    date_local STRING,
    time_local STRING,
    date_gmt STRING,
    time_gmt STRING,
    sample_measurement STRING,
    units_of_measure STRING,
    mdl STRING,
    uncertainty STRING,
    qualifier STRING,
    method_type STRING,
    method_code STRING,
    method_name STRING,
    state_name STRING,
    county_name STRING,
    date_of_last_change STRING
)
PARTITIONED BY (
    year INT,
    parameter_code STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar" = "\"",
    "escapeChar" = "\\"
)
STORED AS TEXTFILE
LOCATION '/air_quality/curated/measurements'
TBLPROPERTIES ("skip.header.line.count" = "1");

-- Mau neu TV3 xuat Parquet (thay the khoi stg_curated_hourly o tren khi da chot):
-- CREATE EXTERNAL TABLE IF NOT EXISTS stg_curated_hourly (...)
-- PARTITIONED BY (year INT, parameter_code STRING)
-- STORED AS PARQUET
-- LOCATION '/air_quality/curated/measurements';

CREATE EXTERNAL TABLE IF NOT EXISTS stg_pig_quality_summary (
    file_name STRING,
    year STRING,
    parameter_code STRING,
    input_rows STRING,
    valid_rows STRING,
    reject_rows STRING,
    duplicate_candidates STRING,
    missing_by_column STRING,
    qualifier_counts STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar" = "\"",
    "escapeChar" = "\\"
)
STORED AS TEXTFILE
LOCATION '/air_quality/output/pig/quality_summary'
TBLPROPERTIES ("skip.header.line.count" = "1");

CREATE EXTERNAL TABLE IF NOT EXISTS stg_flume_logs (
    raw_line STRING
)
STORED AS TEXTFILE
LOCATION '/air_quality/logs/flume';

-- =============================================================================
-- PHAN 4: FACT HOURLY VA CAC BANG TONG HOP / PHAN TICH
-- =============================================================================

CREATE TABLE IF NOT EXISTS fact_hourly_measurement (
    state_code STRING,
    county_code STRING,
    site_num STRING,
    poc STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    datum STRING,
    parameter_name STRING,
    date_local DATE,
    time_local STRING,
    date_gmt DATE,
    time_gmt STRING,
    sample_measurement DOUBLE,
    units_of_measure STRING,
    mdl DOUBLE,
    uncertainty DOUBLE,
    qualifier STRING,
    method_type STRING,
    method_code STRING,
    method_name STRING,
    state_name STRING,
    county_name STRING,
    date_of_last_change DATE
)
PARTITIONED BY (
    year INT,
    parameter_code STRING
)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS agg_hourly_by_site (
    year INT,
    parameter_code STRING,
    parameter_name STRING,
    units_of_measure STRING,
    state_code STRING,
    state_name STRING,
    county_code STRING,
    county_name STRING,
    site_num STRING,
    date_local DATE,
    time_local STRING,
    sample_count BIGINT,
    mean_measurement DOUBLE,
    min_measurement DOUBLE,
    max_measurement DOUBLE
)
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS agg_monthly_by_area (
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
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS aqi_attention_events (
    event_id STRING,
    state_code STRING,
    state_name STRING,
    county_code STRING,
    county_name STRING,
    date_start DATE,
    date_end DATE,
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
STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS data_quality_summary (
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
STORED AS PARQUET;
