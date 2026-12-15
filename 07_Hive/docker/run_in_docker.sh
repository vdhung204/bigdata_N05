#!/usr/bin/env bash
set -euo pipefail

# Chay ben trong container Hive:
#   1. Copy 3 CSV JDBC tu /n05_jdbc_input vao /air_quality/jdbc/ (neu chua co)
#   2. Chay Hive pipeline JDBC/AQI va analytics Hourly
#   3. Tuy chon: kiem thu mau TV3 hoac nghiem thu full 36 partition
#   4. Luu log chay va bang doi chieu vao 10_Evidence/TV4

case "${1:-}" in
    '')
        pipeline=run_jdbc_aqi.sh
        scope=jdbc_aqi
        verify_query=''
        ;;
    --tv3-sample)
        pipeline=run_hive.sh
        scope=tv3_sample
        verify_query=07_verify_tv3_sample.hql
        ;;
    --tv3-full)
        pipeline=run_hive.sh
        scope=tv3_full
        verify_query=07_verify_tv3_full.hql
        ;;
    *)
        echo "Usage: $0 [--tv3-sample|--tv3-full]" >&2
        exit 2
        ;;
esac

mkdir -p /air_quality/jdbc /workspace/10_Evidence/TV4 /workspace/11_Results

(cd /n05_jdbc_input && sha256sum -c SHA256SUMS)

for f in aqs_sites.csv aqs_monitors.csv daily_aqi_by_county.csv; do
    src="/n05_jdbc_input/$f"
    dst="/air_quality/jdbc/$f"
    if [[ ! -f "$src" ]]; then
        echo "Missing $src (check docker-compose volume mount)" >&2
        exit 1
    fi
    if [[ ! -f "$dst" ]]; then
        cp "$src" "$dst"
        echo "Copied $dst"
    else
        if ! cmp -s "$src" "$dst"; then
            echo "Existing JDBC input differs from the verified source: $dst" >&2
            exit 1
        fi
    fi
done

RUN_DIR="/workspace/10_Evidence/TV4/${scope}_$(date -u +%Y%m%dT%H%M%SZ)"
mkdir "$RUN_DIR"
bash "/workspace/07_Hive/scripts/$pipeline" 2>&1 | tee "$RUN_DIR/hive_run.log"

beeline -u "${HIVE_BEELINE_URL:-jdbc:hive2://localhost:10000/default}" --silent=true -e "
USE air_quality;
SELECT 'dim_site', COUNT(*) FROM dim_site
UNION ALL
SELECT 'dim_monitor', COUNT(*) FROM dim_monitor
UNION ALL
SELECT 'fact_daily_summary', COUNT(*) FROM fact_daily_summary
UNION ALL
SELECT 'aqi_attention_events', COUNT(*) FROM aqi_attention_events;

SELECT event_id, state_code, state_name, county_code, county_name, date_start, date_end, duration_days, max_aqi, peak_date, peak_defining_parameter, peak_defining_site
FROM aqi_attention_events
ORDER BY max_aqi DESC, duration_days DESC, date_start ASC
LIMIT 10;
" | tee "$RUN_DIR/jdbc_aqi_counts.txt"

if [[ -n "$verify_query" ]]; then
    beeline -u "${HIVE_BEELINE_URL:-jdbc:hive2://localhost:10000/default}" --force=false \
        -f "/workspace/07_Hive/queries/$verify_query" \
        2>&1 | tee "$RUN_DIR/${scope}_checks.log"
    hdfs dfs -ls -R /air_quality/output/dashboard | tee "$RUN_DIR/dashboard_files.txt"
fi

beeline -u "${HIVE_BEELINE_URL:-jdbc:hive2://localhost:10000/default}" --force=false --silent=true --showHeader=true --outputformat=tsv2 \
    -f /workspace/07_Hive/queries/08_verify_aqi_events.hql > "$RUN_DIR/hive_aqi_events.tsv"
python3 /workspace/07_Hive/scripts/verify_aqi_local.py --input-dir /n05_jdbc_input \
    --hive-events "$RUN_DIR/hive_aqi_events.tsv" 2>&1 | tee "$RUN_DIR/aqi_comparison.log"

echo "DOCKER_TV4_RUN_OK"
