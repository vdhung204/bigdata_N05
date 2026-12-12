#!/usr/bin/env bash
# Resume a failed HDFS run without overwriting previously written output.
set -euo pipefail
[[ $# == 2 ]] || { echo 'Usage: resume_from_annotated.sh <HDFS run root> <new suffix>' >&2; exit 2; }
root="$1"
suffix="$2"
[[ "$suffix" =~ ^[A-Za-z0-9_]+$ ]] || { echo 'Suffix must be alphanumeric/underscore' >&2; exit 2; }
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
out="$root/$suffix"
run_id="$(basename "$root")"
evidence="$repo/10_Evidence/TV3/runs/$run_id/$suffix"
hdfs dfs -test -e "$root/annotated" || { echo "Missing annotated: $root" >&2; exit 1; }
if hdfs dfs -test -e "$out"; then echo "Output exists: $out" >&2; exit 1; fi
hdfs dfs -mkdir -p "$out"
mkdir -p "$evidence"
printf 'source_annotated=%s\noutput_root=%s\n' "$root/annotated" "$out" > "$evidence/run.txt"
cd /tmp
pig -x mapreduce -f "$repo/06_Pig/scripts/02_clean_normalize.pig" \
    -param "ANNOTATED=$root/annotated" -param "CURATED=$out/curated" \
    -param "REJECT=$out/reject" > "$evidence/02_clean.log" 2>&1
pig -x mapreduce -f "$repo/06_Pig/scripts/03_quality_summary.pig" \
    -param "ANNOTATED=$root/annotated" -param "QUALITY=$out/quality" \
    > "$evidence/03_quality.log" 2>&1
for name in record_counts missing_by_column qualifier_counts duplicate_summary; do
    hdfs dfs -cat "$out/quality/$name"/part-* > "$evidence/$name.csv"
done
python3 "$repo/06_Pig/scripts/verify_run.py" sample "$out" "$evidence" > "$evidence/verify.log"
python3 "$repo/06_Pig/scripts/build_hive_quality.py" "$evidence" "$evidence/hive_quality_summary.csv"
hdfs dfs -ls -R "$out" > "$evidence/hdfs_outputs.txt"
hdfs fsck "$out" > "$evidence/hdfs_fsck.txt"
grep -q 'is HEALTHY' "$evidence/hdfs_fsck.txt"
input_rows="$(awk -F= '$1=="input_rows" {print $2}' "$evidence/row_count_reconciliation.txt")"
valid_rows="$(awk -F= '$1=="valid_rows" {print $2}' "$evidence/row_count_reconciliation.txt")"
reject_rows="$(awk -F= '$1=="reject_rows" {print $2}' "$evidence/row_count_reconciliation.txt")"
source_file="$(sed -n 's/^input=//p' "$repo/10_Evidence/TV3/runs/$run_id/run.txt")"
python3 "$repo/05_Flume/scripts/write_processing_log.py" \
    --spool "${AQ_LOG_SPOOL:-$HOME/air_quality_data/logs/spool}" \
    --run-id "$run_id" --job-id "${run_id}_${suffix}_pig_success" \
    --file-name "$(basename "${source_file:-annotated}")" \
    --component pig --status SUCCESS --input-rows "$input_rows" \
    --output-rows "$valid_rows" --reject-rows "$reject_rows" \
    --message "Pig clean, quality, readback and fsck passed at $out" \
    > "$evidence/pig_processing_log_path.txt"
echo "TV3_RESUME_OK output=$out evidence=$evidence"
