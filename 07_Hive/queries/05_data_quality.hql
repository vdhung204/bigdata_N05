-- =============================================================================
-- Big Data N05 - Tong hop chat luong du lieu (TV4)
-- Nguon chinh: /air_quality/output/pig/quality_summary/ tu TV3.
-- =============================================================================

USE air_quality;

INSERT OVERWRITE TABLE data_quality_summary
SELECT
    NULLIF(TRIM(file_name), '') AS file_name,
    CAST(NULLIF(TRIM(year), '') AS INT) AS year,
    NULLIF(TRIM(parameter_code), '') AS parameter_code,
    CAST(NULLIF(TRIM(input_rows), '') AS BIGINT) AS input_rows,
    CAST(NULLIF(TRIM(valid_rows), '') AS BIGINT) AS valid_rows,
    CAST(NULLIF(TRIM(reject_rows), '') AS BIGINT) AS reject_rows,
    CASE
        WHEN CAST(NULLIF(TRIM(input_rows), '') AS BIGINT) > 0
        THEN ROUND(
            100.0 * CAST(NULLIF(TRIM(valid_rows), '') AS DOUBLE)
            / CAST(NULLIF(TRIM(input_rows), '') AS DOUBLE),
            4
        )
        ELSE NULL
    END AS valid_rate_pct,
    CAST(NULLIF(TRIM(duplicate_candidates), '') AS BIGINT) AS duplicate_candidates,
    NULLIF(TRIM(missing_by_column), '') AS missing_by_column,
    NULLIF(TRIM(qualifier_counts), '') AS qualifier_counts
FROM stg_pig_quality_summary
WHERE NULLIF(TRIM(file_name), '') IS NOT NULL;

-- Doi chieu chat luong ngay tren fact_hourly_measurement (missing va qualifier)
SELECT
    year,
    parameter_code,
    COUNT(*) AS curated_rows,
    SUM(CASE WHEN sample_measurement IS NULL THEN 1 ELSE 0 END) AS missing_measurement,
    SUM(CASE WHEN uncertainty IS NULL THEN 1 ELSE 0 END) AS missing_uncertainty,
    SUM(CASE WHEN qualifier IS NOT NULL AND TRIM(qualifier) <> '' THEN 1 ELSE 0 END) AS rows_with_qualifier
FROM fact_hourly_measurement
GROUP BY year, parameter_code
ORDER BY year, parameter_code;
