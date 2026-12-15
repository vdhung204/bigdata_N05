-- =============================================================================
-- Big Data N05 - Nap fact_hourly_measurement va phan tich xu huong thoi gian (TV4)
-- Yeu cau: TV3 da ban giao du lieu tai /air_quality/curated/measurements/
-- =============================================================================

USE air_quality;

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;

-- Loai metadata va du lieu fact cua pham vi cu 2020-2022; giu nguyen 2023-2025.
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2020, parameter_code='44201');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2020, parameter_code='42401');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2020, parameter_code='42101');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2020, parameter_code='42602');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2020, parameter_code='88101');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2020, parameter_code='81102');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2021, parameter_code='44201');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2021, parameter_code='42401');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2021, parameter_code='42101');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2021, parameter_code='42602');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2021, parameter_code='88101');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2021, parameter_code='81102');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2022, parameter_code='44201');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2022, parameter_code='42401');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2022, parameter_code='42101');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2022, parameter_code='42602');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2022, parameter_code='88101');
ALTER TABLE stg_curated_hourly DROP IF EXISTS PARTITION (year=2022, parameter_code='81102');

ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2020, parameter_code='44201');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2020, parameter_code='42401');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2020, parameter_code='42101');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2020, parameter_code='42602');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2020, parameter_code='88101');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2020, parameter_code='81102');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2021, parameter_code='44201');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2021, parameter_code='42401');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2021, parameter_code='42101');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2021, parameter_code='42602');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2021, parameter_code='88101');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2021, parameter_code='81102');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2022, parameter_code='44201');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2022, parameter_code='42401');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2022, parameter_code='42101');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2022, parameter_code='42602');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2022, parameter_code='88101');
ALTER TABLE fact_hourly_measurement DROP IF EXISTS PARTITION (year=2022, parameter_code='81102');

-- Chi dang ky lai 18 partition con lai tren HDFS (2023-2025 x 6 parameter codes).
MSCK REPAIR TABLE stg_curated_hourly;

-- 1. Nap bang fact_hourly_measurement (chi lay cac mau trong pham vi 2023-2025 va 6 chat)
INSERT OVERWRITE TABLE fact_hourly_measurement PARTITION (year, parameter_code)
SELECT
    NULLIF(TRIM(state_code), '') AS state_code,
    NULLIF(TRIM(county_code), '') AS county_code,
    NULLIF(TRIM(site_num), '') AS site_num,
    NULLIF(TRIM(poc), '') AS poc,
    CAST(NULLIF(TRIM(latitude), '') AS DOUBLE) AS latitude,
    CAST(NULLIF(TRIM(longitude), '') AS DOUBLE) AS longitude,
    NULLIF(TRIM(datum), '') AS datum,
    NULLIF(TRIM(parameter_name), '') AS parameter_name,
    CAST(NULLIF(TRIM(date_local), '') AS DATE) AS date_local,
    NULLIF(TRIM(time_local), '') AS time_local,
    CAST(NULLIF(TRIM(date_gmt), '') AS DATE) AS date_gmt,
    NULLIF(TRIM(time_gmt), '') AS time_gmt,
    CAST(NULLIF(TRIM(sample_measurement), '') AS DOUBLE) AS sample_measurement,
    NULLIF(TRIM(units_of_measure), '') AS units_of_measure,
    CAST(NULLIF(TRIM(mdl), '') AS DOUBLE) AS mdl,
    CAST(NULLIF(TRIM(uncertainty), '') AS DOUBLE) AS uncertainty,
    NULLIF(TRIM(qualifier), '') AS qualifier,
    NULLIF(TRIM(method_type), '') AS method_type,
    NULLIF(TRIM(method_code), '') AS method_code,
    NULLIF(TRIM(method_name), '') AS method_name,
    NULLIF(TRIM(state_name), '') AS state_name,
    NULLIF(TRIM(county_name), '') AS county_name,
    CAST(NULLIF(TRIM(date_of_last_change), '') AS DATE) AS date_of_last_change,
    year,
    parameter_code
FROM stg_curated_hourly
WHERE year BETWEEN 2023 AND 2025
  AND parameter_code IN ('44201', '42401', '42101', '42602', '88101', '81102');

-- 2. Tong hop theo gio va tram (nhom theo parameter_code + units_of_measure, khong tron don vi)
INSERT OVERWRITE TABLE agg_hourly_by_site
SELECT
    year,
    parameter_code,
    MAX(parameter_name) AS parameter_name,
    units_of_measure,
    state_code,
    MAX(state_name) AS state_name,
    county_code,
    MAX(county_name) AS county_name,
    site_num,
    date_local,
    time_local,
    COUNT(sample_measurement) AS sample_count,
    ROUND(AVG(sample_measurement), 6) AS mean_measurement,
    MIN(sample_measurement) AS min_measurement,
    MAX(sample_measurement) AS max_measurement
FROM fact_hourly_measurement
WHERE sample_measurement IS NOT NULL
GROUP BY
    year,
    parameter_code,
    units_of_measure,
    state_code,
    county_code,
    site_num,
    date_local,
    time_local;

-- 3. Tong hop theo thang va khu vuc (bang/hat)
INSERT OVERWRITE TABLE agg_monthly_by_area
SELECT
    year,
    DATE_FORMAT(date_local, 'yyyy-MM') AS year_month,
    parameter_code,
    MAX(parameter_name) AS parameter_name,
    units_of_measure,
    state_code,
    MAX(state_name) AS state_name,
    county_code,
    MAX(county_name) AS county_name,
    COUNT(DISTINCT CONCAT(state_code, '-', county_code, '-', site_num)) AS active_sites,
    COUNT(sample_measurement) AS sample_count,
    ROUND(AVG(sample_measurement), 6) AS mean_measurement,
    MIN(sample_measurement) AS min_measurement,
    MAX(sample_measurement) AS max_measurement
FROM fact_hourly_measurement
WHERE sample_measurement IS NOT NULL
  AND date_local IS NOT NULL
GROUP BY
    year,
    DATE_FORMAT(date_local, 'yyyy-MM'),
    parameter_code,
    units_of_measure,
    state_code,
    county_code;

-- 4. Truy van dai dien Q1: Xu huong theo gio trong ngay theo thong so & don vi
SELECT
    parameter_code,
    MAX(parameter_name) AS parameter_name,
    units_of_measure,
    SUBSTR(time_local, 1, 2) AS hour_of_day,
    SUM(sample_count) AS total_samples,
    ROUND(SUM(mean_measurement * sample_count) / SUM(sample_count), 4) AS weighted_mean,
    MIN(min_measurement) AS min_val,
    MAX(max_measurement) AS max_val
FROM agg_hourly_by_site
GROUP BY parameter_code, units_of_measure, SUBSTR(time_local, 1, 2)
ORDER BY parameter_code, units_of_measure, hour_of_day;

-- 5. Truy van dai dien Q2: Xu huong theo nam-thang & do phu tram
SELECT
    year_month,
    parameter_code,
    MAX(parameter_name) AS parameter_name,
    units_of_measure,
    COUNT(DISTINCT CONCAT(state_code, '-', county_code)) AS active_counties,
    SUM(sample_count) AS total_samples,
    ROUND(SUM(mean_measurement * sample_count) / SUM(sample_count), 4) AS weighted_mean
FROM agg_monthly_by_area
GROUP BY year_month, parameter_code, units_of_measure
ORDER BY parameter_code, units_of_measure, year_month;
