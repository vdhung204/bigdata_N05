"""Publish a validated Dashboard bundle for one Airflow run."""

import hashlib
import os
import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

REQUIRED_VIEWS = (
    "dashboard_kpi",
    "dashboard_station_map",
    "dashboard_trend",
    "dashboard_aqi_events",
    "dashboard_data_quality",
    "dashboard_pipeline_status",
)
OPTIONAL_VIEWS = (
    "dashboard_trend_detail",
    "dashboard_aqi_daily",
)
VIEWS = REQUIRED_VIEWS + OPTIONAL_VIEWS


def _view_sources(directory, view):
    candidates = [directory / f"{view}{ext}" for ext in (".csv", ".parquet")]
    sources = [file for file in candidates if file.is_file()]
    multipart = directory / view
    if multipart.is_dir():
        sources.append(multipart)
    return sources


def _validate_view(directory, view):
    sources = _view_sources(directory, view)
    if len(sources) != 1:
        raise ValueError(
            f"Expected one CSV file, Parquet file or Parquet directory for {view}"
        )
    source = sources[0]
    parts = (
        [
            part for part in source.rglob("*")
            if part.is_file()
            and part.suffix in {"", ".parquet"}
            and not part.name.startswith((".", "_"))
        ]
        if source.is_dir()
        else [source]
    )
    if not parts or any(not part.is_file() or not part.stat().st_size for part in parts):
        raise ValueError(f"Missing or empty data file for {view}")


def validate_bundle(directory):
    """Require six core views; validate either optional view when supplied."""
    for view in REQUIRED_VIEWS:
        _validate_view(directory, view)
    for view in OPTIONAL_VIEWS:
        if _view_sources(directory, view):
            _validate_view(directory, view)


def _copy_view(source, destination):
    if source.is_dir():
        shutil.copytree(source, destination)
    else:
        shutil.copy2(source, destination)


def _copy_local_bundle(source, destination):
    if not source.is_dir():
        raise ValueError(f"Dashboard source directory does not exist: {source}")
    for view in REQUIRED_VIEWS:
        sources = _view_sources(source, view)
        if len(sources) != 1:
            raise ValueError(f"Expected exactly one local source for required view {view}")
        _copy_view(sources[0], destination / sources[0].name)
    for view in OPTIONAL_VIEWS:
        sources = _view_sources(source, view)
        if len(sources) > 1:
            raise ValueError(f"Expected at most one local source for optional view {view}")
        if sources:
            _copy_view(sources[0], destination / sources[0].name)


def _copy_hdfs_bundle(destination):
    source = "/air_quality/output/dashboard"
    for view in REQUIRED_VIEWS:
        subprocess.run(
            ["hdfs", "dfs", "-get", f"{source}/{view}", str(destination / view)],
            check=True,
        )
    for view in OPTIONAL_VIEWS:
        exists = subprocess.run(
            ["hdfs", "dfs", "-test", "-e", f"{source}/{view}"],
            check=False,
        )
        if exists.returncode == 0:
            subprocess.run(
                ["hdfs", "dfs", "-get", f"{source}/{view}", str(destination / view)],
                check=True,
            )


def main():
    script = os.environ.get("AQ_DASHBOARD_EXPORT_SCRIPT")
    source_dir = os.environ.get("AQ_DASHBOARD_SOURCE_DIR")
    run_id = os.environ.get("AQ_RUN_ID")
    if script and source_dir:
        sys.exit("Set only one of AQ_DASHBOARD_EXPORT_SCRIPT or AQ_DASHBOARD_SOURCE_DIR")
    if script and not Path(script).is_file():
        sys.exit("AQ_DASHBOARD_EXPORT_SCRIPT does not point to an existing Bash script")
    if not run_id:
        sys.exit("AQ_RUN_ID is required")
    data_root = Path(os.environ.get("AQ_DATA_ROOT") or Path.home() / "air_quality_data")
    root = Path(
        os.environ.get("AQ_DASHBOARD_EXPORT_ROOT") or data_root / "dashboard"
    ).expanduser().resolve()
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
                elif source_dir:
                    _copy_local_bundle(Path(source_dir).expanduser().resolve(), stage)
                else:
                    _copy_hdfs_bundle(stage)
                validate_bundle(stage)
                stage.rename(target)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"Dashboard export failed: {error}")
    optional = [view for view in OPTIONAL_VIEWS if _view_sources(target, view)]
    print(
        f"Dashboard export for {run_id}: {target} "
        f"({len(REQUIRED_VIEWS)} required views; {len(optional)} optional views)"
    )


if __name__ == "__main__":
    main()
