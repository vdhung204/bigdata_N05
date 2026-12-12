#!/usr/bin/env bash
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source_spool="${AQ_LOG_SPOOL:-$HOME/air_quality_data/logs/spool}"
source_file="${TV3_FLUME_SOURCE_FILE:-$(find "$source_spool" -maxdepth 1 -type f -name '*.json' -print -quit)}"
[[ -n "$source_file" ]] || { echo "No closed JSON log in $source_spool" >&2; exit 1; }
python3 -m json.tool "$source_file" > /dev/null
run_id="tv3_flume_$(date -u +%Y%m%dT%H%M%SZ)_$$"
base="$HOME/air_quality_data/tv3_flume/runs/$run_id"
spool="$base/spool"
channel="$base/channel"
sink="${TV3_FLUME_HDFS_ROOT:-/air_quality/logs/flume/$run_id}"
prefix="processing_log_${run_id}"
evidence="$repo/10_Evidence/TV3/runs/$run_id"
mkdir -p "$spool" "$channel" "$evidence"
cp "$source_file" "$spool/$(basename "$source_file")"
sed -e "s|@SPOOL_DIR@|$spool|g" \
    -e "s|@CHANNEL_DIR@|$channel|g" \
    -e "s|@HDFS_PATH@|$sink|g" \
    -e "s|@FILE_PREFIX@|$prefix|g" \
    "$repo/05_Flume/flume.conf" > "$base/flume.conf"
hdfs dfs -mkdir -p "$sink"
printf 'run_id=%s\nsource_log=%s\ntest_spool=%s\nhdfs_sink=%s\nhdfs_prefix=%s\n' \
    "$run_id" "$source_file" "$spool" "$sink" "$prefix" > "$evidence/run.txt"
cd /tmp
set +e
timeout -s TERM 45s flume-ng agent --name agent \
    --conf /opt/flume/conf --conf-file "$base/flume.conf" \
    -Dflume.root.logger=INFO,console > "$evidence/flume_agent.log" 2>&1
code=$?
set -e
if [[ "$code" != 124 && "$code" != 0 ]]; then
    echo "Flume exited with $code; inspect $evidence/flume_agent.log" >&2
    exit "$code"
fi
hdfs dfs -ls "$sink"/"$prefix"* > "$evidence/hdfs_outputs.txt"
hdfs dfs -cat "$sink"/"$prefix"* > "$evidence/hdfs_received.jsonl"
python3 -m json.tool "$evidence/hdfs_received.jsonl" > /dev/null
cmp "$source_file" "$evidence/hdfs_received.jsonl"
echo "FLUME_SMOKE_OK hdfs=$sink evidence=$evidence"
