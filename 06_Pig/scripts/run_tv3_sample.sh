#!/usr/bin/env bash
set -euo pipefail

mode="${1:-test}"
case "$mode" in test|sample) ;; *) echo 'Usage: run_tv3_sample.sh test|sample' >&2; exit 2;; esac
year="${TV3_YEAR:-2020}"
parameter_code="${TV3_PARAMETER_CODE:-88101}"
[[ "$year" =~ ^[0-9]{4}$ && "$parameter_code" =~ ^[0-9]{5}$ ]] || {
    echo 'TV3_YEAR must be 4 digits and TV3_PARAMETER_CODE 5 digits' >&2; exit 2;
}
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
run_id="${AQ_RUN_ID:-tv3_$(date -u +%Y%m%dT%H%M%SZ)_$$}"
output_run="${TV3_OUTPUT_RUN:-$run_id}"
[[ "$output_run" =~ ^[A-Za-z0-9][A-Za-z0-9_.:+-]*$ ]] || {
    echo 'Invalid TV3_OUTPUT_RUN' >&2; exit 2;
}
evidence="${TV3_EVIDENCE_ROOT:-$repo/10_Evidence/TV3/runs}/$output_run"
mkdir -p "$evidence"

if [[ "$mode" == test ]]; then
    input="${TV3_TEST_INPUT:-/home/admin1/air_quality_data/tv3_test/hourly_sample.csv}"
    root="/home/admin1/air_quality_data/tv3_test/runs/$output_run"
    execution=local
    [[ -f "$input" ]] || { echo "Missing input: $input" >&2; exit 1; }
    [[ ! -e "$root" ]] || { echo "Output exists: $root" >&2; exit 1; }
    mkdir -p "$root"
    read_output() { cat "$1"/part-*; }
else
    input="${TV3_SAMPLE_INPUT:-/air_quality/raw/hourly/year=$year/parameter_code=$parameter_code/hourly_${parameter_code}_${year}.csv}"
    root="/air_quality/tv3_runs/$output_run"
    execution=mapreduce
    hdfs dfs -test -e "$input" || { echo "Missing HDFS input: $input" >&2; exit 1; }
    if hdfs dfs -test -e "$root"; then echo "Output exists: $root" >&2; exit 1; fi
    hdfs dfs -mkdir -p "$root"
    read_output() { hdfs dfs -cat "$1"/part-*; }
fi

printf 'mode=%s\nrun_id=%s\ninput=%s\nyear=%s\nparameter_code=%s\noutput_root=%s\nexecution=%s\n' "$mode" "$run_id" "$input" "$year" "$parameter_code" "$root" "$execution" > "$evidence/run.txt"
cd /tmp
pig -x "$execution" -f "$repo/06_Pig/scripts/01_validate_hourly.pig" \
    -param "INPUT=$input" -param "SOURCE_FILE=$input" \
    -param "YEAR=$year" -param "PARAMETER_CODE=$parameter_code" \
    -param "ANNOTATED=$root/annotated" -param "VALIDATION_REPORT=$root/validation_report" \
    > "$evidence/01_validate.log" 2>&1
read_output "$root/validation_report" > "$evidence/validation_report.csv"

pig -x "$execution" -f "$repo/06_Pig/scripts/02_clean_normalize.pig" \
    -param "ANNOTATED=$root/annotated" -param "CURATED=$root/curated" \
    -param "REJECT=$root/reject" > "$evidence/02_clean.log" 2>&1

pig -x "$execution" -f "$repo/06_Pig/scripts/03_quality_summary.pig" \
    -param "ANNOTATED=$root/annotated" -param "QUALITY=$root/quality" \
    > "$evidence/03_quality.log" 2>&1
for name in record_counts missing_by_column qualifier_counts duplicate_summary; do
    read_output "$root/quality/$name" > "$evidence/$name.csv"
done
python3 "$repo/06_Pig/scripts/verify_run.py" "$mode" "$root" "$evidence" > "$evidence/verify.log"
python3 "$repo/06_Pig/scripts/build_hive_quality.py" "$evidence" "$evidence/hive_quality_summary.csv"
if [[ "$mode" == sample ]]; then
    hdfs dfs -ls -R "$root" > "$evidence/hdfs_outputs.txt"
    hdfs fsck "$root" > "$evidence/hdfs_fsck.txt"
    grep -q 'is HEALTHY' "$evidence/hdfs_fsck.txt"
    input_rows="$(awk -F= '$1=="input_rows" {print $2}' "$evidence/row_count_reconciliation.txt")"
    valid_rows="$(awk -F= '$1=="valid_rows" {print $2}' "$evidence/row_count_reconciliation.txt")"
    reject_rows="$(awk -F= '$1=="reject_rows" {print $2}' "$evidence/row_count_reconciliation.txt")"
    python3 "$repo/05_Flume/scripts/write_processing_log.py" \
        --spool "${AQ_LOG_SPOOL:-$HOME/air_quality_data/logs/spool}" \
        --run-id "$run_id" --job-id "${output_run}_pig_success" \
        --file-name "$(basename "$input")" --component pig --status SUCCESS \
        --input-rows "$input_rows" --output-rows "$valid_rows" \
        --reject-rows "$reject_rows" \
        --message "Pig validation, curated, quality, readback and fsck passed at $root" \
        > "$evidence/pig_processing_log_path.txt"
fi
echo "TV3_RUN_OK run_id=$run_id root=$root evidence=$evidence"
