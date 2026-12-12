-- Parameters: ANNOTATED, QUALITY. All outputs are run-specific and provisional.
REGISTER '/opt/pig/lib/piggybank.jar';
loaded = LOAD '$ANNOTATED' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',', 'NO_MULTILINE', 'NOCHANGE', 'SKIP_INPUT_HEADER') AS (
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
    extra_column:chararray,
    source_file:chararray,
    source_year:chararray,
    source_parameter_code:chararray,
    missing_required:int,
    invalid_numeric:int,
    invalid_coordinate:int,
    invalid_date:int,
    invalid_time:int,
    extra_field:int,
    reject_reason:chararray
);
-- Filter headers repeated in each part file. Actual EPA state codes are numeric.
annotated = FILTER loaded BY state_code IS NULL OR state_code != 'state_code';
metrics = FOREACH annotated GENERATE
    source_file, source_year, source_parameter_code,
    (CASE WHEN reject_reason == '' THEN 1L ELSE 0L END) AS valid_flag,
    (CASE WHEN reject_reason != '' THEN 1L ELSE 0L END) AS reject_flag,
    missing_required, invalid_numeric, invalid_coordinate, invalid_date, invalid_time, extra_field;
by_source = GROUP metrics BY (source_file, source_year, source_parameter_code);
record_counts = FOREACH by_source GENERATE
    FLATTEN(group) AS (source_file:chararray, year:chararray, parameter_code:chararray),
    COUNT(metrics) AS input_rows,
    SUM(metrics.valid_flag) AS valid_rows,
    SUM(metrics.reject_flag) AS reject_rows,
    SUM(metrics.missing_required) AS missing_required_rows,
    SUM(metrics.invalid_numeric) AS invalid_numeric_rows,
    SUM(metrics.invalid_coordinate) AS invalid_coordinate_rows,
    SUM(metrics.invalid_date) AS invalid_date_rows,
    SUM(metrics.invalid_time) AS invalid_time_rows,
    SUM(metrics.extra_field) AS extra_field_rows;
STORE record_counts INTO '$QUALITY/record_counts' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',', 'NO_MULTILINE', 'UNIX', 'WRITE_OUTPUT_HEADER');
missing_pairs = FOREACH annotated GENERATE source_file, source_year, source_parameter_code,
    FLATTEN(TOBAG(
      TOTUPLE('state_code', (CASE WHEN state_code IS NULL OR TRIM(state_code) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('county_code', (CASE WHEN county_code IS NULL OR TRIM(county_code) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('site_num', (CASE WHEN site_num IS NULL OR TRIM(site_num) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('parameter_code', (CASE WHEN parameter_code IS NULL OR TRIM(parameter_code) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('poc', (CASE WHEN poc IS NULL OR TRIM(poc) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('latitude', (CASE WHEN latitude IS NULL OR TRIM(latitude) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('longitude', (CASE WHEN longitude IS NULL OR TRIM(longitude) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('datum', (CASE WHEN datum IS NULL OR TRIM(datum) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('parameter_name', (CASE WHEN parameter_name IS NULL OR TRIM(parameter_name) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('date_local', (CASE WHEN date_local IS NULL OR TRIM(date_local) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('time_local', (CASE WHEN time_local IS NULL OR TRIM(time_local) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('date_gmt', (CASE WHEN date_gmt IS NULL OR TRIM(date_gmt) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('time_gmt', (CASE WHEN time_gmt IS NULL OR TRIM(time_gmt) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('sample_measurement', (CASE WHEN sample_measurement IS NULL OR TRIM(sample_measurement) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('units_of_measure', (CASE WHEN units_of_measure IS NULL OR TRIM(units_of_measure) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('mdl', (CASE WHEN mdl IS NULL OR TRIM(mdl) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('uncertainty', (CASE WHEN uncertainty IS NULL OR TRIM(uncertainty) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('qualifier', (CASE WHEN qualifier IS NULL OR TRIM(qualifier) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('method_type', (CASE WHEN method_type IS NULL OR TRIM(method_type) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('method_code', (CASE WHEN method_code IS NULL OR TRIM(method_code) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('method_name', (CASE WHEN method_name IS NULL OR TRIM(method_name) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('state_name', (CASE WHEN state_name IS NULL OR TRIM(state_name) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('county_name', (CASE WHEN county_name IS NULL OR TRIM(county_name) == '' THEN 1L ELSE 0L END)),
      TOTUPLE('date_of_last_change', (CASE WHEN date_of_last_change IS NULL OR TRIM(date_of_last_change) == '' THEN 1L ELSE 0L END))
    )) AS (column_name:chararray, missing_flag:long);
missing_only = FILTER missing_pairs BY missing_flag == 1L;
missing_group = GROUP missing_only BY (source_file, source_year, source_parameter_code, column_name);
missing_counts = FOREACH missing_group GENERATE
    FLATTEN(group) AS (source_file:chararray, year:chararray, parameter_code:chararray, column_name:chararray),
    COUNT(missing_only) AS missing_count;
STORE missing_counts INTO '$QUALITY/missing_by_column' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',', 'NO_MULTILINE', 'UNIX', 'WRITE_OUTPUT_HEADER');
qualifiers = FOREACH annotated GENERATE source_file, source_year, source_parameter_code,
    (CASE WHEN qualifier IS NULL OR TRIM(qualifier) == '' THEN '(EMPTY)' ELSE TRIM(qualifier) END) AS qualifier_value;
qualifier_group = GROUP qualifiers BY (source_file, source_year, source_parameter_code, qualifier_value);
qualifier_counts = FOREACH qualifier_group GENERATE
    FLATTEN(group) AS (source_file:chararray, year:chararray, parameter_code:chararray, qualifier:chararray),
    COUNT(qualifiers) AS record_count;
STORE qualifier_counts INTO '$QUALITY/qualifier_counts' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',', 'NO_MULTILINE', 'UNIX', 'WRITE_OUTPUT_HEADER');
keys = FILTER annotated BY
    state_code IS NOT NULL AND TRIM(state_code) != '' AND
    county_code IS NOT NULL AND TRIM(county_code) != '' AND
    site_num IS NOT NULL AND TRIM(site_num) != '' AND
    parameter_code IS NOT NULL AND TRIM(parameter_code) != '' AND
    poc IS NOT NULL AND TRIM(poc) != '' AND
    date_local IS NOT NULL AND TRIM(date_local) != '' AND
    time_local IS NOT NULL AND TRIM(time_local) != '' AND
    method_code IS NOT NULL AND TRIM(method_code) != '';
keyed = FOREACH keys GENERATE source_file, source_year, source_parameter_code,
    TRIM(state_code) AS state_code, TRIM(county_code) AS county_code,
    TRIM(site_num) AS site_num, TRIM(parameter_code) AS parameter_code,
    TRIM(poc) AS poc, TRIM(date_local) AS date_local,
    TRIM(time_local) AS time_local, TRIM(method_code) AS method_code;
key_group = GROUP keyed BY (source_file, source_year, source_parameter_code,
    state_code, county_code, site_num, parameter_code, poc, date_local, time_local, method_code);
duplicate_keys = FILTER key_group BY COUNT(keyed) > 1L;
duplicate_values = FOREACH duplicate_keys GENERATE 1L AS group_count,
    (COUNT(keyed) - 1L) AS candidate_rows;
zero = FOREACH (LIMIT annotated 1) GENERATE 0L AS group_count, 0L AS candidate_rows;
all_duplicate_values = UNION duplicate_values, zero;
dup_all = GROUP all_duplicate_values ALL;
duplicate_summary = FOREACH dup_all GENERATE
    SUM(all_duplicate_values.group_count) AS duplicate_key_groups,
    SUM(all_duplicate_values.candidate_rows) AS duplicate_candidate_rows;
STORE duplicate_summary INTO '$QUALITY/duplicate_summary' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',', 'NO_MULTILINE', 'UNIX', 'WRITE_OUTPUT_HEADER');
