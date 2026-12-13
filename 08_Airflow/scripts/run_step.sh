#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."

step=${1:?Usage: run_step.sh TASK_ID}
# Save the Airflow values before sourcing host settings.
scope=${AQ_SCOPE:-sample}
run_id=${AQ_RUN_ID:-}
case "$scope" in
    sample|full) ;;
    *) echo "AQ_SCOPE must be sample or full" >&2; exit 2 ;;
esac
if [[ -n ${AQ_PIPELINE_ENV:-} ]]; then
    # This is a shell file maintained by the operator on the worker host.
    source "$AQ_PIPELINE_ENV"
fi
export AQ_SCOPE="$scope" AQ_RUN_ID="$run_id"
if [[ "$step" != validate_input && -z "$AQ_RUN_ID" ]]; then
    echo "AQ_RUN_ID is required for $step" >&2
    exit 2
fi

run_adapter() {
    local setting=$1
    local script=${!setting:-}
    if [[ ! -f "$script" ]]; then
        echo "Set $setting to the agreed Bash entrypoint for $step" >&2
        return 2
    fi
    bash -- "$script"
}

case "$step" in
    validate_input)
        python3 08_Airflow/scripts/check_inputs.py
        ;;
    upload_raw_hdfs)
        bash 02_Hadoop/scripts/run_ingestion.sh "$AQ_SCOPE"
        ;;
    jdbc_import)
        bash 04_JDBC/run_jdbc_logged.sh
        ;;
    verify_flume_logs)
        : "${AQ_FLUME_LOG_GLOB:?Set the TV3 HDFS glob for closed Flume log files}"
        hdfs dfs -text "$AQ_FLUME_LOG_GLOB" | python3 08_Airflow/scripts/check_inputs.py --flume
        ;;
    pig_clean)
        run_adapter AQ_PIG_CLEAN_SCRIPT
        ;;
    hive_load)
        run_adapter AQ_HIVE_LOAD_SCRIPT
        ;;
    hive_analysis)
        run_adapter AQ_HIVE_ANALYSIS_SCRIPT
        ;;
    validate_outputs)
        bash 02_Hadoop/scripts/verify_outputs.sh "$AQ_SCOPE"
        run_adapter AQ_HIVE_VALIDATE_SCRIPT
        ;;
    export_dashboard)
        python3 08_Airflow/scripts/publish_dashboard.py
        ;;
    *)
        echo "Unknown task: $step" >&2
        exit 2
        ;;
esac
