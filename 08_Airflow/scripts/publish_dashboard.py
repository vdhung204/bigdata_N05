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
    "dashboard_trend_detail",
    "dashboard_aqi_daily",
)


def validate_bundle(directory):
    for view in VIEWS:
        candidates = [directory / f"{view}{ext}" for ext in (".csv", ".parquet")]
        sources = [file for file in candidates if file.is_file()]
        multipart = directory / view
        if multipart.is_dir():
            sources.append(multipart)
        if len(sources) != 1:
            raise ValueError(f"Expected one CSV file, Parquet file or Parquet directory for {view}")
        source = sources[0]
        parts = (
            [part for part in source.rglob("*")
             if part.is_file() and part.suffix in {"", ".parquet"} and not part.name.startswith((".", "_"))]
            if source.is_dir() else [source]
        )
        if not parts or any(not part.is_file() or not part.stat().st_size for part in parts):
            raise ValueError(f"Missing or empty data file for {view}")


def main():
    script = os.environ.get("AQ_DASHBOARD_EXPORT_SCRIPT")
    run_id = os.environ.get("AQ_RUN_ID")
    if script and not Path(script).is_file():
        sys.exit("AQ_DASHBOARD_EXPORT_SCRIPT does not point to an existing Bash script")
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
                if script:
                    env = {**os.environ, "AQ_DASHBOARD_EXPORT_DIR": str(stage)}
                    subprocess.run(["bash", "--", script], env=env, check=True)
                else:
                    source = "/air_quality/output/dashboard"
                    for view in VIEWS:
                        subprocess.run(
                            ["hdfs", "dfs", "-get", f"{source}/{view}", str(stage / view)],
                            check=True,
                        )
                validate_bundle(stage)
                stage.rename(target)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"Dashboard export failed: {error}")
    print(f"Dashboard export for {run_id}: {target}")


if __name__ == "__main__":
    main()
