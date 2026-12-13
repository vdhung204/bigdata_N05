REGISTER '/opt/pig/lib/piggybank.jar';

raw = LOAD '/home/admin1/air_quality_data/tv3_test/hourly_sample.csv'
USING org.apache.pig.piggybank.storage.CSVExcelStorage(
    ',', 'NO_MULTILINE', 'NOCHANGE', 'SKIP_INPUT_HEADER'
)
AS (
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
    date_of_last_change:chararray
);

first_rows = LIMIT raw 5;
DUMP first_rows;

grouped = GROUP raw ALL;
counts = FOREACH grouped GENERATE COUNT(raw) AS input_rows;
DUMP counts;
