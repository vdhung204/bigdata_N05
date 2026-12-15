#!/usr/bin/env bash
# Publish a verified run to the paths consumed by TV4, without replacing data.
set -euo pipefail
[[ $# == 1 ]] || { echo 'Usage: publish_hive_handoff.sh <verified HDFS output root>' >&2; exit 2; }
root="${1%/}"
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
evidence_root="${TV3_EVIDENCE_ROOT:-$repo/10_Evidence/TV3/runs}"
if [[ "$(dirname "$root")" == /air_quality/tv3_runs ]]; then
    run_id="$(basename "$root")"
    suffix=verified
    evidence="$evidence_root/$run_id"
else
    suffix="$(basename "$root")"
    run_id="$(basename "$(dirname "$root")")"
    evidence="$evidence_root/$run_id/$suffix"
fi
metadata="$evidence_root/$run_id/run.txt"
[[ -f "$metadata" && -f "$evidence/row_count_reconciliation.txt" && \
   -f "$evidence/hive_quality_summary.csv" && -f "$evidence/hdfs_fsck.txt" ]] || {
    echo "Missing verified handoff evidence: $evidence" >&2; exit 1;
}
grep -q 'reconciled=True' "$evidence/row_count_reconciliation.txt"
grep -q 'curated_columns=23' "$evidence/row_count_reconciliation.txt"
grep -q 'reject_columns=29' "$evidence/row_count_reconciliation.txt"
grep -q 'is HEALTHY' "$evidence/hdfs_fsck.txt"
year="$(awk -F= '$1=="year" {print $2}' "$metadata")"
parameter_code="$(awk -F= '$1=="parameter_code" {print $2}' "$metadata")"
[[ "$year" =~ ^[0-9]{4}$ && "$parameter_code" =~ ^[0-9]{5}$ ]] || {
    echo 'Invalid year or parameter code in run metadata' >&2; exit 1;
}

curated="/air_quality/curated/measurements/year=$year/parameter_code=$parameter_code"
reject="/air_quality/reject/hourly/year=$year/parameter_code=$parameter_code"
quality="/air_quality/output/pig/quality_summary/quality_${year}_${parameter_code}_${run_id}_${suffix}.csv"
for source in "$root/curated/_SUCCESS" "$root/reject/_SUCCESS"; do
    hdfs dfs -test -e "$source" || { echo "Missing source: $source" >&2; exit 1; }
done
for target in "$curated" "$reject" "$quality"; do
    if hdfs dfs -test -e "$target"; then
        echo "Official output already exists: $target" >&2; exit 1
    fi
done

hdfs dfs -mkdir -p "$(dirname "$curated")" "$(dirname "$reject")" "$(dirname "$quality")"
hdfs dfs -cp "$root/curated" "$curated"
hdfs dfs -cp "$root/reject" "$reject"
hdfs dfs -put "$evidence/hive_quality_summary.csv" "$quality"
hdfs dfs -ls -R "$curated" "$reject" "$quality" > "$evidence/published_hdfs_outputs.txt"
hdfs fsck "$curated" > "$evidence/published_curated_fsck.txt"
grep -q 'is HEALTHY' "$evidence/published_curated_fsck.txt"
printf 'run_id=%s\nsource=%s\ncurated=%s\nreject=%s\nquality=%s\n' \
    "$run_id" "$root" "$curated" "$reject" "$quality" > "$evidence/published_paths.txt"
echo "TV3_HIVE_HANDOFF_OK curated=$curated reject=$reject quality=$quality"
