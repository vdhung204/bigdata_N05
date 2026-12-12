-- Pig 0.18.0. Parameters: INPUT, SOURCE_FILE, YEAR, PARAMETER_CODE, ANNOTATED, VALIDATION_REPORT.
-- Output is provisional until TV4 confirms the final curated format.
REGISTER '/opt/pig/lib/piggybank.jar';
raw = LOAD '$INPUT' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',', 'NO_MULTILINE', 'NOCHANGE', 'SKIP_INPUT_HEADER') AS (
    state_code:chararray,
    county_code:chararray,
    site_num:chararray,
    parameter_code:chararray,
    poc:chararray,
    latitude:chararray,
    longitude:chararray,
    datum:chararray,
    parameter_name:chararray,
    date_local:chararray,
    time_local:chararray,
    date_gmt:chararray,
    time_gmt:chararray,
    sample_measurement:chararray,
    units_of_measure:chararray,
    mdl:chararray,
    uncertainty:chararray,
    qualifier:chararray,
    method_type:chararray,
    method_code:chararray,
    method_name:chararray,
    state_name:chararray,
    county_name:chararray,
    date_of_last_change:chararray,
    extra_column:chararray
);
flags = FOREACH raw GENERATE
    state_code,
    county_code,
    site_num,
    parameter_code,
    poc,
    latitude,
    longitude,
    datum,
    parameter_name,
    date_local,
    time_local,
    date_gmt,
    time_gmt,
    sample_measurement,
    units_of_measure,
    mdl,
    uncertainty,
    qualifier,
    method_type,
    method_code,
    method_name,
    state_name,
    county_name,
    date_of_last_change,
    extra_column,
    '$SOURCE_FILE' AS source_file,
    '$YEAR' AS source_year,
    '$PARAMETER_CODE' AS source_parameter_code,
    (CASE WHEN (state_code IS NULL OR TRIM(state_code) == '') OR
        (county_code IS NULL OR TRIM(county_code) == '') OR
        (site_num IS NULL OR TRIM(site_num) == '') OR
        (parameter_code IS NULL OR TRIM(parameter_code) == '') OR
        (poc IS NULL OR TRIM(poc) == '') OR
        (datum IS NULL OR TRIM(datum) == '') OR
        (parameter_name IS NULL OR TRIM(parameter_name) == '') OR
        (date_local IS NULL OR TRIM(date_local) == '') OR
        (time_local IS NULL OR TRIM(time_local) == '') OR
        (date_gmt IS NULL OR TRIM(date_gmt) == '') OR
        (time_gmt IS NULL OR TRIM(time_gmt) == '') OR
        (sample_measurement IS NULL OR TRIM(sample_measurement) == '') OR
        (units_of_measure IS NULL OR TRIM(units_of_measure) == '') OR
        (method_type IS NULL OR TRIM(method_type) == '') OR
        (method_code IS NULL OR TRIM(method_code) == '') OR
        (method_name IS NULL OR TRIM(method_name) == '') OR
        (state_name IS NULL OR TRIM(state_name) == '') OR
        (county_name IS NULL OR TRIM(county_name) == '') THEN 1 ELSE 0 END) AS missing_required,
    (CASE WHEN (latitude IS NOT NULL AND TRIM(latitude) != '' AND NOT (TRIM(latitude) MATCHES '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$')) OR
        (longitude IS NOT NULL AND TRIM(longitude) != '' AND NOT (TRIM(longitude) MATCHES '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$')) OR
        (sample_measurement IS NOT NULL AND TRIM(sample_measurement) != '' AND NOT (TRIM(sample_measurement) MATCHES '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$')) OR
        (mdl IS NOT NULL AND TRIM(mdl) != '' AND NOT (TRIM(mdl) MATCHES '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$')) OR
        (uncertainty IS NOT NULL AND TRIM(uncertainty) != '' AND NOT (TRIM(uncertainty) MATCHES '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$')) THEN 1 ELSE 0 END) AS invalid_numeric,
    (CASE WHEN (latitude IS NOT NULL AND TRIM(latitude) != '' AND
        (TRIM(latitude) MATCHES '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$') AND
        ((double)TRIM(latitude) < -90.0 OR (double)TRIM(latitude) > 90.0)) OR
        (longitude IS NOT NULL AND TRIM(longitude) != '' AND
        (TRIM(longitude) MATCHES '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$') AND
        ((double)TRIM(longitude) < -180.0 OR (double)TRIM(longitude) > 180.0))
        THEN 1 ELSE 0 END) AS invalid_coordinate,
    (CASE WHEN (date_local IS NOT NULL AND TRIM(date_local) != '' AND NOT (TRIM(date_local) MATCHES '^(?!0000)(?:[0-9]{4}-(?:(?:0[13578]|1[02])-(?:0[1-9]|[12][0-9]|3[01])|(?:0[469]|11)-(?:0[1-9]|[12][0-9]|30)|02-(?:0[1-9]|1[0-9]|2[0-8]))|(?:[0-9]{2}(?:0[48]|[2468][048]|[13579][26])|(?:0[48]|[2468][048]|[13579][26])00)-02-29)$')) OR
        (date_gmt IS NOT NULL AND TRIM(date_gmt) != '' AND NOT (TRIM(date_gmt) MATCHES '^(?!0000)(?:[0-9]{4}-(?:(?:0[13578]|1[02])-(?:0[1-9]|[12][0-9]|3[01])|(?:0[469]|11)-(?:0[1-9]|[12][0-9]|30)|02-(?:0[1-9]|1[0-9]|2[0-8]))|(?:[0-9]{2}(?:0[48]|[2468][048]|[13579][26])|(?:0[48]|[2468][048]|[13579][26])00)-02-29)$')) OR
        (date_of_last_change IS NOT NULL AND TRIM(date_of_last_change) != '' AND NOT (TRIM(date_of_last_change) MATCHES '^(?!0000)(?:[0-9]{4}-(?:(?:0[13578]|1[02])-(?:0[1-9]|[12][0-9]|3[01])|(?:0[469]|11)-(?:0[1-9]|[12][0-9]|30)|02-(?:0[1-9]|1[0-9]|2[0-8]))|(?:[0-9]{2}(?:0[48]|[2468][048]|[13579][26])|(?:0[48]|[2468][048]|[13579][26])00)-02-29)$')) THEN 1 ELSE 0 END) AS invalid_date,
    (CASE WHEN (time_local IS NOT NULL AND TRIM(time_local) != '' AND NOT (TRIM(time_local) MATCHES '^([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9])?$')) OR
        (time_gmt IS NOT NULL AND TRIM(time_gmt) != '' AND NOT (TRIM(time_gmt) MATCHES '^([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9])?$')) THEN 1 ELSE 0 END) AS invalid_time,
    (CASE WHEN extra_column IS NOT NULL AND TRIM(extra_column) != '' THEN 1 ELSE 0 END) AS extra_field;
annotated = FOREACH flags GENERATE
    state_code,
    county_code,
    site_num,
    parameter_code,
    poc,
    latitude,
    longitude,
    datum,
    parameter_name,
    date_local,
    time_local,
    date_gmt,
    time_gmt,
    sample_measurement,
    units_of_measure,
    mdl,
    uncertainty,
    qualifier,
    method_type,
    method_code,
    method_name,
    state_name,
    county_name,
    date_of_last_change,
    extra_column,
    source_file, source_year, source_parameter_code,
    missing_required, invalid_numeric, invalid_coordinate, invalid_date, invalid_time, extra_field,
    CONCAT(CONCAT(CONCAT(CONCAT(CONCAT(
      (CASE WHEN missing_required == 1 THEN 'MISSING_REQUIRED;' ELSE '' END),
      (CASE WHEN invalid_numeric == 1 THEN 'INVALID_NUMERIC;' ELSE '' END)),
      (CASE WHEN invalid_coordinate == 1 THEN 'INVALID_COORDINATE;' ELSE '' END)),
      (CASE WHEN invalid_date == 1 THEN 'INVALID_DATE;' ELSE '' END)),
      (CASE WHEN invalid_time == 1 THEN 'INVALID_TIME;' ELSE '' END)),
      (CASE WHEN extra_field == 1 THEN 'EXTRA_FIELD;' ELSE '' END)) AS reject_reason;
STORE annotated INTO '$ANNOTATED' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',', 'NO_MULTILINE', 'UNIX', 'WRITE_OUTPUT_HEADER');
summary_input = FOREACH annotated GENERATE missing_required, invalid_numeric, invalid_coordinate, invalid_date, invalid_time, extra_field,
    (CASE WHEN reject_reason == '' THEN 1L ELSE 0L END) AS valid_flag,
    (CASE WHEN reject_reason != '' THEN 1L ELSE 0L END) AS reject_flag;
g = GROUP summary_input ALL;
summary = FOREACH g GENERATE
    COUNT(summary_input) AS input_rows,
    SUM(summary_input.valid_flag) AS valid_rows,
    SUM(summary_input.reject_flag) AS reject_rows,
    SUM(summary_input.missing_required) AS missing_required_rows,
    SUM(summary_input.invalid_numeric) AS invalid_numeric_rows,
    SUM(summary_input.invalid_coordinate) AS invalid_coordinate_rows,
    SUM(summary_input.invalid_date) AS invalid_date_rows,
    SUM(summary_input.invalid_time) AS invalid_time_rows,
    SUM(summary_input.extra_field) AS extra_field_rows;
STORE summary INTO '$VALIDATION_REPORT' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',', 'NO_MULTILINE', 'UNIX', 'WRITE_OUTPUT_HEADER');
