"""Read-only Airflow acceptance for TV4's completed 18-partition handoff."""
from datetime import timedelta
from pathlib import Path
import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

REPO = Path(__file__).resolve().parents[2]
SCRIPT = REPO / "08_Airflow" / "scripts" / "validate_existing_tv4_handoff.py"
TV4_EXPORT = Path.home() / "bigdata_N05_tv2_full_review" / "11_Results" / "TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z"
DASHBOARD_PYTHON = Path.home() / "bigdata_N05_tv2_full_review" / "09_Dashboard" / ".venv-linux" / "bin" / "python"
EVIDENCE_ROOT = REPO / "10_Evidence" / "TV5" / "airflow_validation"


def validation_task(task_id: str, check: str, timeout_minutes: int = 10) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=(
            'set -euo pipefail; '
            'airflow_run_id="$' + '{AQ_RUN_ID:?}"; evidence_root="$' + '{AQ_VALIDATION_EVIDENCE_ROOT:?}"; '
            'dashboard_export="$' + '{AQ_TV4_DASHBOARD_EXPORT_DIR:?}"; dashboard_python="$' + '{AQ_DASHBOARD_PYTHON:?}"; '
            'hive_table="$' + '{AQ_VALIDATION_HIVE_TABLE:?}"; source "$HOME/n05_pipeline.env"; '
            'export AQ_RUN_ID="$airflow_run_id" AQ_VALIDATION_EVIDENCE_ROOT="$evidence_root" '
            'AQ_TV4_DASHBOARD_EXPORT_DIR="$dashboard_export" AQ_DASHBOARD_PYTHON="$dashboard_python" '
            'AQ_VALIDATION_HIVE_TABLE="$hive_table"; '
            f'python3 -u "{SCRIPT}" {check}'
        ),
        cwd=str(REPO),
        env={
            "AQ_RUN_ID": "{{ run_id }}",
            "AQ_VALIDATION_EVIDENCE_ROOT": str(EVIDENCE_ROOT),
            "AQ_TV4_DASHBOARD_EXPORT_DIR": str(TV4_EXPORT),
            "AQ_DASHBOARD_PYTHON": str(DASHBOARD_PYTHON),
            "AQ_VALIDATION_HIVE_TABLE": "air_quality.fact_hourly_measurement",
        },
        append_env=True,
        execution_timeout=timedelta(minutes=timeout_minutes),
        retries=0,
        do_xcom_push=False,
    )


with DAG(
    dag_id="epa_air_quality_pipeline",
    description="Read-only acceptance of TV4's existing 18-partition handoff; no ingestion/JDBC/Pig/Hive writes",
    start_date=pendulum.datetime(2026, 12, 16, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    is_paused_upon_creation=True,
    default_args={"owner": "tv5", "retries": 0},
    tags=["epa", "aqs", "tv4-handoff", "18-partitions", "read-only"],
) as dag:
    hdfs = validation_task("validate_hdfs_curated_quality_18", "hdfs", 15)
    hive = validation_task("validate_hive_partitions_quality_18", "hive", 10)
    dashboard = validation_task("validate_dashboard_parquet_6", "dashboard", 10)
    flume = validation_task("validate_flume_jsonl_18", "flume", 10)
    evidence = validation_task("publish_validation_evidence", "summary", 3)
    [hdfs, hive, dashboard, flume] >> evidence
