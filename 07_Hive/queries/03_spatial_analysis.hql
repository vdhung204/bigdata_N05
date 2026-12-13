-- =============================================================================
-- Big Data N05 - Phan tich khong gian theo bang, hat va tram (TV4)
-- Luon JOIN du khoa Site (state_code, county_code, site_num) va khong tron don vi.
-- =============================================================================

USE air_quality;

-- 1. Thong ke danh muc tram va monitor hien co tu JDBC (chay duoc ngay)
SELECT
    s.state_code,
    s.state_name,
    COUNT(DISTINCT CONCAT(s.state_code, '-', s.county_code, '-', s.site_num)) AS total_sites,
    COUNT(DISTINCT CONCAT(m.state_code, '-', m.county_code, '-', m.site_num, '-', m.parameter_code, '-', m.poc)) AS total_monitors_all_params,
    COUNT(DISTINCT CASE
        WHEN m.parameter_code IN ('44201', '42401', '42101', '42602', '88101', '81102')
        THEN CONCAT(m.state_code, '-', m.county_code, '-', m.site_num, '-', m.parameter_code, '-', m.poc)
    END) AS total_monitors_6_scope
FROM dim_site s
LEFT JOIN dim_monitor m
    ON s.state_code = m.state_code
   AND s.county_code = m.county_code
   AND s.site_num = m.site_num
GROUP BY s.state_code, s.state_name
ORDER BY total_sites DESC
LIMIT 20;

-- 2. Xep hang khu vuc (bang/hat) theo nong do trung binh va do phu mau (sau khi co curated)
SELECT
    a.year,
    a.parameter_code,
    MAX(a.parameter_name) AS parameter_name,
    a.units_of_measure,
    a.state_code,
    a.state_name,
    a.county_code,
    a.county_name,
    SUM(a.sample_count) AS total_samples,
    MAX(a.active_sites) AS max_active_sites_in_month,
    ROUND(SUM(a.mean_measurement * a.sample_count) / SUM(a.sample_count), 4) AS weighted_mean,
    MAX(a.max_measurement) AS peak_measurement
FROM agg_monthly_by_area a
GROUP BY
    a.year,
    a.parameter_code,
    a.units_of_measure,
    a.state_code,
    a.state_name,
    a.county_code,
    a.county_name
HAVING SUM(a.sample_count) >= 100
ORDER BY a.year DESC, a.parameter_code, weighted_mean DESC
LIMIT 50;

-- 3. Phan tich theo loai khu vuc (location_setting) va su dung dat (land_use)
SELECT
    f.parameter_code,
    f.units_of_measure,
    COALESCE(s.location_setting, 'UNKNOWN') AS location_setting,
    COALESCE(s.land_use, 'UNKNOWN') AS land_use,
    COUNT(DISTINCT CONCAT(f.state_code, '-', f.county_code, '-', f.site_num)) AS site_count,
    COUNT(f.sample_measurement) AS sample_count,
    ROUND(AVG(f.sample_measurement), 4) AS mean_measurement,
    MAX(f.sample_measurement) AS max_measurement
FROM fact_hourly_measurement f
INNER JOIN dim_site s
    ON f.state_code = s.state_code
   AND f.county_code = s.county_code
   AND f.site_num = s.site_num
WHERE f.sample_measurement IS NOT NULL
GROUP BY
    f.parameter_code,
    f.units_of_measure,
    COALESCE(s.location_setting, 'UNKNOWN'),
    COALESCE(s.land_use, 'UNKNOWN')
ORDER BY f.parameter_code, f.units_of_measure, sample_count DESC;
