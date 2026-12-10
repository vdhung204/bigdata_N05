-- =============================================================================
-- Big Data N05 - Phan tich AQI va gom dot su kien AQI can chu y (TV4)
-- Chay duoc ngay tren fact_daily_summary (1.955.380 dong tu Daily AQI by County).
-- Luu y quy tac DATA_CONTRACT.md:
--   - Dung AQI EPA cong bo cap hat/ngay; khong tu tinh AQI tu 1 phep do hourly.
--   - Gom ngay lien tiep (AQI >= 101) theo state_code + county_code.
--   - Nguong 101-150, 151-200, 201+ la quy tac phan tich noi bo, khong thay the canh bao chinh thuc.
--   - defining_parameter/defining_site la thuoc tinh cua ngay dinh (peak_date), khong gan cho ca dot theo monitor.
-- =============================================================================

USE air_quality;

WITH high_aqi AS (
    SELECT
        state_code,
        state_name,
        county_code,
        county_name,
        aqi_date,
        aqi,
        category,
        defining_parameter,
        defining_site,
        DATE_SUB(
            aqi_date,
            CAST(ROW_NUMBER() OVER (PARTITION BY state_code, county_code ORDER BY aqi_date) AS INT)
        ) AS grp_key
    FROM fact_daily_summary
    WHERE aqi >= 101
      AND aqi_date IS NOT NULL
),
ranked_days AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY state_code, county_code, grp_key
            ORDER BY aqi DESC, aqi_date ASC
        ) AS peak_rn
    FROM high_aqi
)
INSERT OVERWRITE TABLE aqi_attention_events
SELECT
    CONCAT(
        state_code, '_', county_code, '_',
        DATE_FORMAT(MIN(aqi_date), 'yyyyMMdd'), '_',
        DATE_FORMAT(MAX(aqi_date), 'yyyyMMdd')
    ) AS event_id,
    state_code,
    MAX(state_name) AS state_name,
    county_code,
    MAX(county_name) AS county_name,
    MIN(aqi_date) AS date_start,
    MAX(aqi_date) AS date_end,
    CAST(DATEDIFF(MAX(aqi_date), MIN(aqi_date)) + 1 AS INT) AS duration_days,
    MAX(aqi) AS max_aqi,
    ROUND(AVG(CAST(aqi AS DOUBLE)), 2) AS avg_aqi,
    MAX(CASE WHEN peak_rn = 1 THEN category END) AS max_category,
    CAST(SUM(CASE WHEN aqi BETWEEN 101 AND 150 THEN 1 ELSE 0 END) AS INT) AS days_101_150,
    CAST(SUM(CASE WHEN aqi BETWEEN 151 AND 200 THEN 1 ELSE 0 END) AS INT) AS days_151_200,
    CAST(SUM(CASE WHEN aqi > 200 THEN 1 ELSE 0 END) AS INT) AS days_over_200,
    CASE
        WHEN MAX(aqi) > 200 THEN '201+ (Very Unhealthy/Hazardous - Internal)'
        WHEN MAX(aqi) >= 151 THEN '151-200 (Unhealthy - Internal)'
        ELSE '101-150 (USG - Internal)'
    END AS severity_band,
    MAX(CASE WHEN peak_rn = 1 THEN aqi_date END) AS peak_date,
    MAX(CASE WHEN peak_rn = 1 THEN defining_parameter END) AS peak_defining_parameter,
    MAX(CASE WHEN peak_rn = 1 THEN defining_site END) AS peak_defining_site
FROM ranked_days
GROUP BY state_code, county_code, grp_key;

-- 1. Thong ke tong quan su kien AQI theo nam bat dau va muc do noi bo
SELECT
    YEAR(date_start) AS start_year,
    severity_band,
    COUNT(*) AS event_count,
    SUM(duration_days) AS total_event_days,
    MAX(duration_days) AS max_duration_days,
    MAX(max_aqi) AS highest_aqi
FROM aqi_attention_events
GROUP BY YEAR(date_start), severity_band
ORDER BY start_year, highest_aqi DESC;

-- 2. Top 20 dot su kien AQI dai ngay hoac AQI cao nhat (dung de doi chieu mau voi CSV nguon)
SELECT
    event_id,
    state_code,
    state_name,
    county_code,
    county_name,
    date_start,
    date_end,
    duration_days,
    max_aqi,
    avg_aqi,
    max_category,
    peak_date,
    peak_defining_parameter,
    peak_defining_site
FROM aqi_attention_events
ORDER BY max_aqi DESC, duration_days DESC, date_start ASC
LIMIT 20;
