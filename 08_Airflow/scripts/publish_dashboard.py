"""Publish the complete set of dashboard exports for an Airflow run."""

import hashlib
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

VIEWS = (
    "dashboard_kpi",
    "dashboard_station_map",
    "dashboard_trend",
    "dashboard_aqi_events",
    "dashboard_data_quality",
    "dashboard_pipeline_status",
)


def validate_bundle(directory):
    for view in VIEWS:
        candidates = [directory / f"{view}{ext}" for ext in (".csv", ".parquet")]
        files = [file for file in candidates if file.is_file()]
        if len(files) != 1 or not files[0].stat().st_size:
            raise ValueError(f"Expected one nonempty CSV or Parquet export for {view}")


def main():
    script = os.environ.get("AQ_DASHBOARD_EXPORT_SCRIPT")
    run_id = os.environ.get("AQ_RUN_ID")
    if not script or not Path(script).is_file():
        sys.exit("Set AQ_DASHBOARD_EXPORT_SCRIPT to the agreed TV4 Bash entrypoint")
    if not run_id:
        sys.exit("AQ_RUN_ID is required")
    data_root = Path(os.environ.get("AQ_DATA_ROOT") or Path.home() / "air_quality_data")
    root = Path(os.environ.get("AQ_DASHBOARD_EXPORT_ROOT") or data_root / "dashboard").expanduser().resolve()
    run_key = hashlib.sha256(run_id.encode()).hexdigest()[:20]
    target = root / f"run-{run_key}"
    try:
        root.mkdir(parents=True, exist_ok=True)
        if target.exists():
            validate_bundle(target)
        else:
            with TemporaryDirectory(prefix=".export-", dir=root) as temporary:
                stage = Path(temporary) / "bundle"
                stage.mkdir()
                env = {**os.environ, "AQ_DASHBOARD_EXPORT_DIR": str(stage)}
                subprocess.run(["bash", "--", script], env=env, check=True)
                validate_bundle(stage)
                stage.rename(target)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"Dashboard export failed: {error}")
    print(f"Dashboard export for {run_id}: {target}")


if __name__ == "__main__":
    main()
