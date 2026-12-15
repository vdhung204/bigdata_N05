#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."

step=${1:?Usage: run_step.sh TASK_ID}
# Save the Airflow values before sourcing host settings.
scope=${AQ_SCOPE:-sample}
run_id=${AQ_RUN_ID:-}
case "$scope" in
    sample|sample_pm|full) ;;
    *) echo "AQ_SCOPE must be sample, sample_pm or full" >&2; exit 2 ;;
esac
if [[ -n ${AQ_PIPELINE_ENV:-} ]]; then
    # This is a shell file maintained by the operator on the worker host.
    source "$AQ_PIPELINE_ENV"
fi
export AQ_SCOPE="$scope" AQ_RUN_ID="$run_id"
if [[ "$step" != validate_input && "$AQ_SCOPE" == full ]]; then
    echo "The integrated Pig/Hive workflow supports sample and sample_pm" >&2
    exit 2
fi
if [[ "$step" != validate_input && -z "$AQ_RUN_ID" ]]; then
    echo "AQ_RUN_ID is required for $step" >&2
    exit 2
fi
if [[ -n "$AQ_RUN_ID" && ! "$AQ_RUN_ID" =~ ^[A-Za-z0-9][A-Za-z0-9_.:+-]*$ ]]; then
    echo "Invalid run ID for the workflow" >&2
    exit 2
fi

codes=(88101)
if [[ "$AQ_SCOPE" == sample_pm ]]; then
    codes+=(81102)
fi

case "$step" in
    validate_input)
        python3 08_Airflow/scripts/check_inputs.py
        ;;
    preflight)
        python3 08_Airflow/scripts/preflight.py
        ;;
    upload_raw_hdfs)
        bash 02_Hadoop/scripts/run_ingestion.sh sample
        if [[ "$AQ_SCOPE" == sample_pm ]]; then
            python3 02_Hadoop/scripts/bootstrap_data.py --scope sample --year 2020 --code 81102
            # Verify PM10 before Pig starts consuming the second parameter.
            bash 02_Hadoop/scripts/verify_outputs.sh sample_pm
        fi
        ;;
    jdbc_import)
        bash 04_JDBC/run_jdbc_logged.sh
        ;;
    verify_flume_logs)
        glob=${AQ_FLUME_LOG_GLOB:-/air_quality/logs/flume/processing_log*}
        hdfs dfs -ls -C "$glob" |
            while IFS= read -r path; do
                [[ "$path" == *.tmp ]] || hdfs dfs -text "$path"
            done |
            python3 08_Airflow/scripts/check_inputs.py --flume
        ;;
    pig_clean)
        for code in "${codes[@]}"; do
            for target in /air_quality/{curated/measurements,reject/hourly}/year=2020/parameter_code="$code"; do
                if hdfs dfs -test -e "$target"; then
                    echo "Sample output already exists at $target. Use a fresh integration HDFS namespace." >&2
                    exit 1
                fi
            done
        done
        export TV3_EVIDENCE_ROOT="${TV3_EVIDENCE_ROOT:-${AQ_DATA_ROOT:-$HOME/air_quality_data}/airflow/pig}"
        for code in "${codes[@]}"; do
            output_run="$AQ_RUN_ID"
            if [[ "$AQ_SCOPE" == sample_pm ]]; then
                output_run="${AQ_RUN_ID}_$code"
            fi
            TV3_YEAR=2020 TV3_PARAMETER_CODE="$code" TV3_OUTPUT_RUN="$output_run" \
                bash 06_Pig/scripts/run_tv3_sample.sh sample
            bash 06_Pig/scripts/publish_hive_handoff.sh "/air_quality/tv3_runs/$output_run"
        done
        ;;
    hive_load)
        bash 07_Hive/scripts/run_jdbc_aqi.sh --skip-dashboard-export
        ;;
    hive_analysis)
        bash 07_Hive/scripts/run_hive.sh --skip-jdbc
        ;;
    validate_outputs)
        bash 02_Hadoop/scripts/verify_outputs.sh "$AQ_SCOPE"
        beeline -u "${HIVE_BEELINE_URL:-jdbc:hive2://localhost:10000/default}" --force=false \
            --hivevar "n05_sample_run=$AQ_RUN_ID" --hivevar "n05_scope=$AQ_SCOPE" \
            -f 08_Airflow/scripts/validate_sample.hql
        ;;
    export_dashboard)
        python3 08_Airflow/scripts/publish_dashboard.py
        ;;
    *)
        echo "Unknown task: $step" >&2
        exit 2
        ;;
esac
