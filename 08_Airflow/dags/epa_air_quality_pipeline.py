from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

REPO = Path(__file__).resolve().parents[2]
STEPS = {
    "validate_input": (1, 0),
    "preflight": (3, 0),
    "upload_raw_hdfs": (360, 0),
    "jdbc_import": (60, 0),
    "pig_clean": (360, 0),
    "verify_flume_logs": (3, 5),
    "hive_load": (60, 0),
    "hive_analysis": (180, 0),
    "validate_outputs": (30, 0),
    "export_dashboard": (30, 0),
}

with DAG(
    dag_id="epa_air_quality_pipeline",
    description="Điều phối pipeline US EPA AQS",
    start_date=pendulum.datetime(2026, 12, 9, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"scope": Param("sample", type="string", enum=["sample", "sample_pm"])},
    tags=["epa", "aqs"],
) as dag:
    tasks = []
    for task_id, (timeout_minutes, retries) in STEPS.items():
        tasks.append(
            BashOperator(
                task_id=task_id,
                bash_command=f"bash 08_Airflow/scripts/run_step.sh {task_id}",
                cwd=str(REPO),
                env={"AQ_RUN_ID": "{{ run_id }}", "AQ_SCOPE": "{{ params.scope }}"},
                append_env=True,
                execution_timeout=timedelta(minutes=timeout_minutes),
                retries=retries,
                retry_delay=timedelta(minutes=1),
                skip_on_exit_code=None,
                do_xcom_push=False,
            )
        )

    for upstream, downstream in zip(tasks, tasks[1:]):
        upstream >> downstream
