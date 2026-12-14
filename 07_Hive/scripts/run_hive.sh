#!/usr/bin/env bash
set -euo pipefail

# Entrypoint day du cho Airflow / tich hop toan tuyen (TV4).
# Yeu cau: TV2 da nap /air_quality/jdbc/*.csv va TV3 da nap curated + quality_summary.
case "${1:-}" in
    '') skip_jdbc=false ;;
    --skip-jdbc) skip_jdbc=true ;;
    *) echo 'Usage: run_hive.sh [--skip-jdbc]' >&2; exit 2 ;;
esac

cd -- "$(dirname -- "$0")/.."

ROOT="${AQ_DATA_ROOT:-$HOME/air_quality_data}"
SPOOL="${AQ_LOG_SPOOL:-$ROOT/logs/spool}"
mkdir -p "$SPOOL" "$(dirname "$SPOOL")/pending"

JOB_ID="$(date -u +%Y%m%dT%H%M%S)_$(python3 -c 'import uuid; print(uuid.uuid4().hex[:8])')"
RUN_ID="${AQ_RUN_ID:-$JOB_ID}"

run_hql() {
    local file="$1"
    echo "=== Running HiveQL: $file ==="
    if [[ -n "${HIVE_BEELINE_URL:-}" ]]; then
        beeline -u "$HIVE_BEELINE_URL" -f "$file"
    elif command -v hive >/dev/null 2>&1; then
        hive -f "$file"
    elif command -v beeline >/dev/null 2>&1; then
        beeline -u "jdbc:hive2://localhost:10000/default" -f "$file"
    else
        echo "Neither hive nor beeline found in PATH" >&2
        return 127
    fi
}

check_inputs() {
    local path counts directories files bytes name
    for path in /air_quality/jdbc/{aqs_sites,aqs_monitors,daily_aqi_by_county}.csv; do
        hdfs dfs -test -s "$path" || { echo "Missing or empty: $path" >&2; return 1; }
    done
    for path in /air_quality/curated/measurements /air_quality/output/pig/quality_summary /air_quality/logs/flume; do
        counts=$(hdfs dfs -count "$path") || return 1
        read -r directories files bytes name <<< "$counts"
        if [[ "${bytes:-0}" -eq 0 ]]; then
            echo "No input data under $path" >&2
            return 1
        fi
    done
}

status=SUCCESS
msg="TV4 full Hive analytics and dashboard export completed"

if ! check_inputs; then
    status=FAILED
    msg="Missing required HDFS inputs (JDBC, curated, quality summary, or Flume logs)"
elif ! "$skip_jdbc" && ! bash scripts/run_jdbc_aqi.sh --skip-dashboard-export; then
    status=FAILED
    msg="Failed JDBC/AQI Hive stage"
elif ! run_hql "queries/02_trend_analysis.hql"; then
    status=FAILED
    msg="Failed queries/02_trend_analysis.hql"
elif ! run_hql "queries/03_spatial_analysis.hql"; then
    status=FAILED
    msg="Failed queries/03_spatial_analysis.hql"
elif ! run_hql "queries/05_data_quality.hql"; then
    status=FAILED
    msg="Failed queries/05_data_quality.hql"
elif ! run_hql "queries/06_dashboard_views.hql"; then
    status=FAILED
    msg="Failed queries/06_dashboard_views.hql"
elif ! run_hql "queries/09_dashboard_details.hql"; then
    status=FAILED
    msg="Failed queries/09_dashboard_details.hql"
fi

python3 - "$SPOOL" "$RUN_ID" "$JOB_ID" "$status" "$msg" <<'PY'
import json, sys
from datetime import datetime, timezone
from pathlib import Path

spool = Path(sys.argv[1])
run_id, job_id, status, message = sys.argv[2:]
pending = spool.parent / "pending"
pending.mkdir(parents=True, exist_ok=True)
p = pending / f"{job_id}.json"
p.write_text(
    json.dumps(
        {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "run_id": run_id,
            "job_id": job_id,
            "file_name": None,
            "component": "hive",
            "status": status,
            "input_rows": None,
            "output_rows": None,
            "reject_rows": None,
            "message": message,
        },
        ensure_ascii=False,
    ) + "\n",
    encoding="utf-8",
)
p.replace(spool / p.name)
PY

echo "TV4_HIVE_FULL_STATUS=$status"
[[ "$status" == "SUCCESS" ]]
