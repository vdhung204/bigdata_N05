#!/usr/bin/env bash
set -Eeuo pipefail

# Run on the WSL host from the repository root.
# If all 36 TV3 partitions are already staged in the Hive Docker volume,
# run the complete TV4 pipeline. Otherwise run JDBC + Daily AQI analysis.
# On exit (success or failure), commit and push TV4 evidence only.

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

COMPOSE_FILE="07_Hive/docker/docker-compose.yml"
PROJECT="n05-tv4"
SERVICE="hive4"
EXPECTED_BRANCH="feat/tv3-full-hive-verification-20261215"
BRANCH="$(git branch --show-current 2>/dev/null || true)"
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)"
HOST_EVIDENCE_DIR="10_Evidence/TV4/host_runs"
mkdir -p "$HOST_EVIDENCE_DIR"
HOST_LOG="$HOST_EVIDENCE_DIR/tv4_pipeline_${RUN_ID}.log"
ALLOW_PUSH=0
exec > >(tee -a "$HOST_LOG") 2>&1

push_evidence() {
  if [[ "$ALLOW_PUSH" != "1" ]]; then
    echo "EVIDENCE_NOT_PUSHED: branch/remote preflight did not pass."
    return 0
  fi
  git add 10_Evidence/TV4/
  if [[ -d "11_Results/tv4_local_check" ]]; then
    git add 11_Results/tv4_local_check/
  fi
  if ! git diff --cached --quiet; then
    git commit -m "tv4: save Hive pipeline evidence ${RUN_ID}"
    git push -u origin "$BRANCH"
    echo "TV4_EVIDENCE_PUSHED branch=$BRANCH"
  else
    echo "NO_NEW_TV4_EVIDENCE_TO_COMMIT"
  fi
}

finish() {
  local rc=$?
  trap - EXIT
  echo "PIPELINE_EXIT_CODE=$rc"
  if ! push_evidence; then
    echo "ERROR: could not commit/push TV4 evidence." >&2
    [[ "$rc" -ne 0 ]] || rc=25
  fi
  exit "$rc"
}
trap finish EXIT

echo "=================================================="
echo " TV4 PIPELINE: DAILY AQI / FULL TV3 / GIT EVIDENCE"
echo "=================================================="
echo "RUN_ID=$RUN_ID"
echo "GIT_BRANCH=${BRANCH:-DETACHED_HEAD}"
echo "HOST_LOG=$HOST_LOG"

if [[ -z "$BRANCH" ]]; then
  echo "ERROR: detached HEAD; checkout the TV4 feature branch first." >&2
  exit 20
fi
if [[ "$BRANCH" != "$EXPECTED_BRANCH" ]]; then
  echo "ERROR: checkout $EXPECTED_BRANCH before running; current branch is $BRANCH." >&2
  exit 21
fi
git remote get-url origin >/dev/null
ALLOW_PUSH=1

command -v docker >/dev/null
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" config --quiet
CID="$(docker compose -p "$PROJECT" -f "$COMPOSE_FILE" ps -q "$SERVICE")"
[[ -n "$CID" ]] || { echo "ERROR: Hive container is not created. Start it first." >&2; exit 22; }
STATUS="$(docker inspect -f '{{.State.Status}}' "$CID")"
[[ "$STATUS" == "running" ]] || { echo "ERROR: Hive container status=$STATUS" >&2; exit 23; }
echo "CONTAINER=$CID STATUS=$STATUS"

docker compose -p "$PROJECT" -f "$COMPOSE_FILE" exec -T "$SERVICE" python3 - <<'PY'
import socket
with socket.create_connection(("127.0.0.1", 10000), timeout=5):
    print("HIVESERVER2_READY")
PY

read -r CURATED_PARTITIONS QUALITY_FILES FLUME_FILES < <(
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" exec -T "$SERVICE" bash -lc '
    c=$(find /air_quality/curated/measurements -type d -name "parameter_code=*" 2>/dev/null | wc -l)
    q=$(find /air_quality/output/pig/quality_summary -maxdepth 1 -type f -name "*.csv" 2>/dev/null | wc -l)
    f=$(find /air_quality/logs/flume -type f 2>/dev/null | wc -l)
    printf "%s %s %s\n" "$c" "$q" "$f"
  '
)
echo "TV3_STAGED_CURATED_PARTITIONS=$CURATED_PARTITIONS"
echo "TV3_STAGED_QUALITY_CSV=$QUALITY_FILES"
echo "TV3_STAGED_FLUME_FILES=$FLUME_FILES"

if (( CURATED_PARTITIONS >= 36 && QUALITY_FILES >= 36 && FLUME_FILES >= 36 )); then
  echo "========== FULL TV3 INPUTS DETECTED: RUN FULL TV4 =========="
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" exec -T "$SERVICE" \
    bash /workspace/07_Hive/docker/run_in_docker.sh --tv3-full
  echo "TV4_FULL_36_PARTITION_PIPELINE_COMPLETED"
else
  echo "========== FULL TV3 INPUTS NOT READY: RUN JDBC + DAILY AQI =========="
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" exec -T "$SERVICE" \
    bash /workspace/07_Hive/docker/run_in_docker.sh
  echo "TV4_JDBC_DAILY_AQI_PIPELINE_COMPLETED"
  echo "TV4_FULL_PENDING: stage 36 curated partitions, 36 quality CSV files and 36 Flume log files, then rerun this script."
fi

echo "TV4_PIPELINE_SCRIPT_FINISHED"
