-- =============================================================================
-- Big Data N05 - Nap 3 bang JDBC vao Dimension va Daily Fact (TV4)
-- Chay duoc ngay khi /air_quality/jdbc_staging/ da co 3 CSV tu TV4_JDBC_DATA.zip.
-- =============================================================================

USE air_quality;

INSERT OVERWRITE TABLE dim_site
SELECT
    NULLIF(TRIM(state_code), '') AS state_code,
    NULLIF(TRIM(county_code), '') AS county_code,
    NULLIF(TRIM(site_number), '') AS site_num,
    CAST(NULLIF(TRIM(latitude), '') AS DOUBLE) AS latitude,
    CAST(NULLIF(TRIM(longitude), '') AS DOUBLE) AS longitude,
    NULLIF(TRIM(datum), '') AS datum,
    CAST(NULLIF(TRIM(elevation), '') AS DOUBLE) AS elevation,
    NULLIF(TRIM(land_use), '') AS land_use,
    NULLIF(TRIM(location_setting), '') AS location_setting,
    CAST(NULLIF(TRIM(site_established_date), '') AS DATE) AS site_established_date,
    CAST(NULLIF(TRIM(site_closed_date), '') AS DATE) AS site_closed_date,
    NULLIF(TRIM(met_site_state_code), '') AS met_site_state_code,
    NULLIF(TRIM(met_site_county_code), '') AS met_site_county_code,
    NULLIF(TRIM(met_site_site_number), '') AS met_site_site_num,
    NULLIF(TRIM(met_site_type), '') AS met_site_type,
    CAST(NULLIF(TRIM(met_site_distance), '') AS DOUBLE) AS met_site_distance,
    NULLIF(TRIM(met_site_direction), '') AS met_site_direction,
    CAST(NULLIF(TRIM(gmt_offset), '') AS DOUBLE) AS gmt_offset,
    NULLIF(TRIM(owning_agency), '') AS owning_agency,
    NULLIF(TRIM(local_site_name), '') AS local_site_name,
    NULLIF(TRIM(address), '') AS address,
    NULLIF(TRIM(zip_code), '') AS zip_code,
    NULLIF(TRIM(state_name), '') AS state_name,
    NULLIF(TRIM(county_name), '') AS county_name,
    NULLIF(TRIM(city_name), '') AS city_name,
    NULLIF(TRIM(cbsa_name), '') AS cbsa_name,
    NULLIF(TRIM(tribe_name), '') AS tribe_name,
    CAST(NULLIF(TRIM(extraction_date), '') AS DATE) AS extraction_date
FROM stg_aqs_sites;

INSERT OVERWRITE TABLE dim_monitor
SELECT
    NULLIF(TRIM(state_code), '') AS state_code,
    NULLIF(TRIM(county_code), '') AS county_code,
    NULLIF(TRIM(site_number), '') AS site_num,
    NULLIF(TRIM(parameter_code), '') AS parameter_code,
    NULLIF(TRIM(parameter_name), '') AS parameter_name,
    NULLIF(TRIM(poc), '') AS poc,
    CAST(NULLIF(TRIM(latitude), '') AS DOUBLE) AS latitude,
    CAST(NULLIF(TRIM(longitude), '') AS DOUBLE) AS longitude,
    NULLIF(TRIM(datum), '') AS datum,
    CAST(NULLIF(TRIM(first_year_of_data), '') AS INT) AS first_year_of_data,
    CAST(NULLIF(TRIM(last_sample_date), '') AS DATE) AS last_sample_date,
    NULLIF(TRIM(monitor_type), '') AS monitor_type,
    NULLIF(TRIM(networks), '') AS networks,
    NULLIF(TRIM(reporting_agency), '') AS reporting_agency,
    NULLIF(TRIM(pqao), '') AS pqao,
    NULLIF(TRIM(collecting_agency), '') AS collecting_agency,
    NULLIF(TRIM(exclusions), '') AS exclusions,
    NULLIF(TRIM(monitoring_objective), '') AS monitoring_objective,
    NULLIF(TRIM(last_method_code), '') AS last_method_code,
    NULLIF(TRIM(last_method), '') AS last_method,
    NULLIF(TRIM(measurement_scale), '') AS measurement_scale,
    NULLIF(TRIM(measurement_scale_definition), '') AS measurement_scale_definition,
    NULLIF(TRIM(naaqs_primary_monitor), '') AS naaqs_primary_monitor,
    NULLIF(TRIM(qa_primary_monitor), '') AS qa_primary_monitor,
    NULLIF(TRIM(local_site_name), '') AS local_site_name,
    NULLIF(TRIM(address), '') AS address,
    NULLIF(TRIM(state_name), '') AS state_name,
    NULLIF(TRIM(county_name), '') AS county_name,
    NULLIF(TRIM(city_name), '') AS city_name,
    NULLIF(TRIM(cbsa_name), '') AS cbsa_name,
    NULLIF(TRIM(tribe_name), '') AS tribe_name,
    CAST(NULLIF(TRIM(extraction_date), '') AS DATE) AS extraction_date
FROM stg_aqs_monitors;

INSERT OVERWRITE TABLE fact_daily_summary
SELECT
    NULLIF(TRIM(state_name), '') AS state_name,
    NULLIF(TRIM(county_name), '') AS county_name,
    NULLIF(TRIM(state_code), '') AS state_code,
    NULLIF(TRIM(county_code), '') AS county_code,
    CAST(NULLIF(TRIM(aqi_date), '') AS DATE) AS aqi_date,
    CAST(NULLIF(TRIM(aqi), '') AS INT) AS aqi,
    NULLIF(TRIM(category), '') AS category,
    NULLIF(TRIM(defining_parameter), '') AS defining_parameter,
    NULLIF(TRIM(defining_site), '') AS defining_site,
    CAST(NULLIF(TRIM(number_of_sites_reporting), '') AS INT) AS number_of_sites_reporting
FROM stg_daily_aqi_by_county;

-- Kiem tra so dong sau khi nap (ky vong: 20994 / 370090 / 1955380)
SELECT 'dim_site' AS table_name, COUNT(*) AS row_count FROM dim_site
UNION ALL
SELECT 'dim_monitor' AS table_name, COUNT(*) AS row_count FROM dim_monitor
UNION ALL
SELECT 'fact_daily_summary' AS table_name, COUNT(*) AS row_count FROM fact_daily_summary;
