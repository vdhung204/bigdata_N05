#!/usr/bin/env bash
set -euo pipefail

# Chay phan Hive khong phu thuoc TV3:
#   - Tao database & bang (01_create_tables.hql)
#   - Nap dim_site, dim_monitor, fact_daily_summary (02_load_jdbc_tables.hql)
#   - Tinh aqi_attention_events (04_aqi_events.hql)
#   - Tao 6 view va export Parquet ra /air_quality/output/dashboard/<view>/ (06_dashboard_views.hql)

cd -- "$(dirname -- "$0")/.."

export_stage=1
case "${1:-}" in
    '') ;;
    --skip-dashboard-export) export_stage=0 ;;
    *) echo "Usage: $0 [--skip-dashboard-export]" >&2; exit 2 ;;
esac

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

prepare_hdfs_dirs() {
    hdfs dfs -mkdir -p \
        /air_quality/jdbc_staging/aqs_sites \
        /air_quality/jdbc_staging/aqs_monitors \
        /air_quality/jdbc_staging/daily_aqi_by_county \
        /air_quality/curated/measurements \
        /air_quality/output/pig/quality_summary \
        /air_quality/logs/flume \
        /air_quality/output/dashboard || return 1

    for tbl in aqs_sites aqs_monitors daily_aqi_by_county; do
        local src="/air_quality/jdbc/${tbl}.csv"
        local dst="/air_quality/jdbc_staging/${tbl}/${tbl}.csv"
        hdfs dfs -test -e "$src" || { echo "Missing JDBC file on HDFS: $src" >&2; return 1; }
        local src_size
        src_size=$(hdfs dfs -stat '%b' "$src") || return 1
        if hdfs dfs -test -e "$dst"; then
            local dst_size
            dst_size=$(hdfs dfs -stat '%b' "$dst") || return 1
            if [[ "$src_size" != "$dst_size" ]]; then
                hdfs dfs -cp -f "$src" "$dst" || return 1
            fi
        else
            hdfs dfs -cp "$src" "$dst" || return 1
        fi
    done
}

status=SUCCESS
msg="TV4 JDBC and Daily AQI completed"

if ! prepare_hdfs_dirs; then
    status=FAILED
    msg="Failed preparing HDFS staging directories for JDBC"
elif ! run_hql "ddl/01_create_tables.hql"; then
    status=FAILED
    msg="Failed running ddl/01_create_tables.hql"
elif ! run_hql "ddl/02_load_jdbc_tables.hql"; then
    status=FAILED
    msg="Failed running ddl/02_load_jdbc_tables.hql"
elif ! run_hql "queries/04_aqi_events.hql"; then
    status=FAILED
    msg="Failed running queries/04_aqi_events.hql"
elif [[ "$export_stage" == 1 ]] && ! run_hql "queries/06_dashboard_views.hql"; then
    status=FAILED
    msg="Failed running queries/06_dashboard_views.hql"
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
            "component": "hive_jdbc_aqi",
            "status": status,
            "input_rows": 2346464,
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

echo "TV4_JDBC_AQI_STATUS=$status"
[[ "$status" == "SUCCESS" ]]
