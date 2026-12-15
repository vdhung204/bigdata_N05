#!/usr/bin/env bash
set -Eeuo pipefail

# Run on the WSL host from the repository root.
# Reuses verified 2023-2025 curated files already in the Docker volume,
# stages 18 matching quality/Flume inputs, runs TV4, exports six Parquet sets,
# and pushes compact evidence (never the Parquet payloads).

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

COMPOSE_FILE="07_Hive/docker/docker-compose.yml"
PROJECT="n05-tv4"
SERVICE="hive4"
EXPECTED_BRANCH="${TV4_EXPECTED_BRANCH:-docs/tv4-docker-alignment-20261215}"
BRANCH="$(git branch --show-current 2>/dev/null || true)"
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)"
STAGE_RUN_ID="${TV4_STAGE_RUN_ID:-$RUN_ID}"
HOST_EVIDENCE_DIR="10_Evidence/TV4/host_runs"
mkdir -p "$HOST_EVIDENCE_DIR"
HOST_LOG="$HOST_EVIDENCE_DIR/tv4_full_pipeline_${RUN_ID}.log"
STAGE_EVIDENCE_DIR="10_Evidence/TV4/tv3_three_year_stage_${STAGE_RUN_ID}"
EXPORT_EVIDENCE=""
HANDOFF_DIR=""
ALLOW_PUSH=0
exec > >(tee -a "$HOST_LOG") 2>&1

push_evidence() {
  if [[ "$ALLOW_PUSH" != "1" ]]; then
    echo "EVIDENCE_NOT_PUSHED: branch/remote preflight did not pass."
    return 0
  fi

  # Commit only artifacts created by this run. Leave older/unrelated local
  # evidence untouched; in particular, do not sweep every file under TV4.
  if [[ -f "$HOST_LOG" ]]; then git add "$HOST_LOG"; fi
  if [[ -d "$STAGE_EVIDENCE_DIR" ]]; then git add "$STAGE_EVIDENCE_DIR"; fi

  local hive_evidence_dir=""
  hive_evidence_dir="$(find 10_Evidence/TV4 -maxdepth 1 -type d -name 'tv3_full_*' \
    -printf '%T@ %p\\n' 2>/dev/null | sort -nr | head -1 | cut -d' ' -f2- || true)"
  if [[ -n "$hive_evidence_dir" && -d "$hive_evidence_dir" ]]; then
    git add "$hive_evidence_dir"
  fi
  if [[ -n "$EXPORT_EVIDENCE" && -d "$EXPORT_EVIDENCE" ]]; then
    git add "$EXPORT_EVIDENCE"
  fi
  if [[ -n "$HANDOFF_DIR" && -d "$HANDOFF_DIR" ]]; then
    git add "$HANDOFF_DIR"
  fi

  local bad=""
  while IFS= read -r path; do
    case "$path" in
      10_Evidence/TV3/runs/*|10_Evidence/TV4/*|11_Results/tv4_local_check/*|11_Results/tv4_full_handoff/*) ;;
      *) bad+="$path"$'\n' ;;
    esac
  done < <(git diff --cached --name-only)

  if [[ -n "$bad" ]]; then
    echo "ERROR: unrelated staged files prevent safe evidence commit:"
    printf "%s" "$bad"
    return 1
  fi

  if ! git diff --cached --quiet; then
    git commit -m "tv4: three-year 18-partition pipeline evidence ${RUN_ID}"
    git push -u origin "$BRANCH"
    echo "TV3_TV4_EVIDENCE_PUSHED branch=$BRANCH"
  else
    echo "NO_NEW_EVIDENCE_TO_COMMIT"
  fi
}

finish() {
  local rc=$?
  trap - EXIT
  echo "PIPELINE_EXIT_CODE=$rc"
  if ! push_evidence; then
    echo "ERROR: pipeline evidence could not be pushed." >&2
    [[ "$rc" -ne 0 ]] || rc=25
  fi
  exit "$rc"
}
trap finish EXIT

echo "=================================================="
echo " TV4 THREE-YEAR PIPELINE: 18 TV3 PARTITIONS -> HIVE -> TV5"
echo "=================================================="
echo "RUN_ID=$RUN_ID"
echo "STAGE_RUN_ID=$STAGE_RUN_ID"
echo "GIT_BRANCH=${BRANCH:-DETACHED_HEAD}"
echo "HOST_LOG=$HOST_LOG"

if [[ "$BRANCH" != "$EXPECTED_BRANCH" ]]; then
  echo "ERROR: checkout $EXPECTED_BRANCH before running; current branch is $BRANCH." >&2
  exit 21
fi

git remote get-url origin >/dev/null
git fetch origin
if ! git merge-base --is-ancestor "origin/$BRANCH" HEAD; then
  echo "ERROR: local branch is behind or diverged from origin/$BRANCH. Sync it before running." >&2
  exit 24
fi
ALLOW_PUSH=1

command -v docker >/dev/null
command -v python3 >/dev/null
command -v hdfs >/dev/null
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" config --quiet

CID="$(docker compose -p "$PROJECT" -f "$COMPOSE_FILE" ps -q "$SERVICE")"
[[ -n "$CID" ]] || { echo "ERROR: Hive container is not created." >&2; exit 22; }
STATUS="$(docker inspect -f '{{.State.Status}}' "$CID")"
[[ "$STATUS" == "running" ]] || { echo "ERROR: Hive container status=$STATUS" >&2; exit 23; }
echo "CONTAINER=$CID STATUS=$STATUS"

# Stage into a unique temporary directory; live inputs are not replaced until
# every staged file and reused curated file passes SHA-256 and the 18/18 checks.
python3 07_Hive/docker/stage_tv3_hdfs_to_docker.py \
  --container "$CID" \
  --run-id "$STAGE_RUN_ID"

# Keep the sample Dashboard output as a rollback copy before full overwrite.
docker exec "$CID" bash -lc '
set -Eeuo pipefail
RUN="$1"
BACKUP="/air_quality/_handoff_backups/$RUN"
mkdir -p "$BACKUP"
if [[ -d /air_quality/output/dashboard ]]; then
  mv /air_quality/output/dashboard "$BACKUP/dashboard_previous"
fi
mkdir -p /air_quality/output/dashboard
' _ "$RUN_ID"

echo "========== RUN FULL TV4 HIVE PIPELINE =========="
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" exec -T "$SERVICE" \
  bash /workspace/07_Hive/docker/run_in_docker.sh --tv3-full

echo "========== COPY SIX PARQUET DATASETS FOR TV5 =========="
EXPORT_DIR="11_Results/TV4_DASHBOARD_EXPORT_FULL_${RUN_ID}"
mkdir -p "$EXPORT_DIR"
docker cp "$CID:/air_quality/output/dashboard/." "$EXPORT_DIR/"

VIEWS=(
  dashboard_kpi
  dashboard_station_map
  dashboard_trend
  dashboard_aqi_events
  dashboard_data_quality
  dashboard_pipeline_status
)

EXPORT_EVIDENCE="10_Evidence/TV4/full_export_${RUN_ID}"
HANDOFF_DIR="11_Results/tv4_full_handoff/$RUN_ID"
mkdir -p "$EXPORT_EVIDENCE" "$HANDOFF_DIR"

printf "view\tfiles\tbytes\n" > "$EXPORT_EVIDENCE/export_counts.tsv"
for view in "${VIEWS[@]}"; do
  dir="$EXPORT_DIR/$view"
  [[ -d "$dir" ]] || { echo "ERROR: missing export view $view" >&2; exit 30; }
  files="$(find "$dir" -type f ! -name '.*' | wc -l | tr -d ' ')"
  bytes="$(du -sb "$dir" | awk '{print $1}')"
  [[ "$files" -gt 0 ]] || { echo "ERROR: empty Parquet export $view" >&2; exit 31; }
  printf "%s\t%s\t%s\n" "$view" "$files" "$bytes" \
    | tee -a "$EXPORT_EVIDENCE/export_counts.tsv"
done

find "$EXPORT_DIR" -type f -print0 | sort -z \
  | xargs -0 sha256sum > "$EXPORT_EVIDENCE/export_sha256.txt"

cat > "$HANDOFF_DIR/README.md" <<EOF
# TV4 full-data handoff to TV5

- Run ID: $RUN_ID
- Source scope: 2023-2025 x six EPA parameter codes (18 partitions).
- Hive runtime: Apache Hive 4.0.1 in Docker Compose.
- Container output: /air_quality/output/dashboard/
- Host export directory: $EXPORT_DIR
- Evidence: $EXPORT_EVIDENCE/

The six directories below are the TV5 Parquet contract:
dashboard_kpi, dashboard_station_map, dashboard_trend,
dashboard_aqi_events, dashboard_data_quality, dashboard_pipeline_status.

The Parquet payload is intentionally excluded from GitHub. Share the host export
directory with TV5 through the team's agreed storage channel.
EOF

cp "$EXPORT_EVIDENCE/export_counts.tsv" "$HANDOFF_DIR/export_counts.tsv"

echo "TV5_EXPORT_DIR=$EXPORT_DIR"
echo "TV5_HANDOFF_DIR=$HANDOFF_DIR"
echo "TV4_THREE_YEAR_18_PARTITION_PIPELINE_COMPLETED"
echo "TV5_SIX_PARQUET_EXPORT_READY"
