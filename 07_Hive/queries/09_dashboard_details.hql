USE air_quality;

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=10000;
SET hive.exec.max.dynamic.partitions.pernode=10000;

-- Monthly data keeps its existing dashboard_trend export.
CREATE EXTERNAL TABLE IF NOT EXISTS export_dashboard_trend_detail (
    period_start STRING,
    county_code STRING,
    county_name STRING,
    parameter_name STRING,
    units_of_measure STRING,
    sample_count BIGINT,
    mean_measurement DOUBLE,
    min_measurement DOUBLE,
    max_measurement DOUBLE
)
PARTITIONED BY (granularity STRING, year INT, parameter_code STRING, state_code STRING)
STORED AS PARQUET
LOCATION '/air_quality/output/dashboard/dashboard_trend_detail';

INSERT OVERWRITE TABLE export_dashboard_trend_detail
PARTITION (granularity, year, parameter_code, state_code)
SELECT period_start, county_code, MAX(county_name), MAX(parameter_name), units_of_measure,
       COUNT(sample_measurement), AVG(sample_measurement), MIN(sample_measurement),
       MAX(sample_measurement), granularity, year, parameter_code, state_code
FROM fact_hourly_measurement
LATERAL VIEW STACK(3,
    'hour', CASE WHEN time_local RLIKE '^([01][0-9]|2[0-3]):[0-5][0-9]'
                 THEN CONCAT(CAST(date_local AS STRING), ' ', SUBSTR(time_local, 1, 2), ':00:00') END,
    'day', CAST(date_local AS STRING),
    'year', CONCAT(CAST(YEAR(date_local) AS STRING), '-01-01')
) periods AS granularity, period_start
WHERE period_start IS NOT NULL
  AND sample_measurement IS NOT NULL
  AND state_code IS NOT NULL
GROUP BY period_start, county_code, year, parameter_code, units_of_measure, granularity, state_code;

CREATE EXTERNAL TABLE IF NOT EXISTS export_dashboard_aqi_daily (
    state_name STRING,
    county_name STRING,
    county_code STRING,
    aqi_date DATE,
    aqi INT,
    category STRING,
    defining_parameter STRING,
    defining_site STRING,
    number_of_sites_reporting INT,
    state_code STRING
)
PARTITIONED BY (year INT)
STORED AS PARQUET
LOCATION '/air_quality/output/dashboard/dashboard_aqi_daily';

INSERT OVERWRITE TABLE export_dashboard_aqi_daily PARTITION (year)
SELECT state_name, county_name, county_code, aqi_date, aqi, category,
       defining_parameter, defining_site, number_of_sites_reporting, state_code, YEAR(aqi_date)
FROM fact_daily_summary
WHERE aqi_date IS NOT NULL AND state_code IS NOT NULL;
