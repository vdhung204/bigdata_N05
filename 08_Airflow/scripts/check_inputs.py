"""Validate the source manifest and verify current-run jobs in Flume."""

import argparse
import json
import os
import re
import sys
from pathlib import Path
from urllib.parse import urlparse

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "02_Hadoop" / "scripts"))
from bootstrap_data import select


def selected_files(scope):
    if scope not in {"sample", "sample_pm", "full"}:
        raise ValueError("AQ_SCOPE must be sample, sample_pm or full")
    rows = select("sample" if scope == "sample_pm" else scope, "2020", "88101")
    if scope == "sample_pm":
        rows = rows + [row for row in select("sample", "2020", "81102")
                       if row["file_name"] == "hourly_81102_2020.zip"]
    for row in rows:
        name = row["file_name"]
        url = urlparse(row["source_url"])
        if (
            int(row["size_bytes"]) <= 0
            or not re.fullmatch(r"[a-fA-F0-9]{64}", row["sha256"])
            or (url.scheme, url.netloc, url.path)
            != ("https", "aqs.epa.gov", f"/aqsweb/airdata/{name}")
            or row["status"] not in {"ZIP_VERIFIED", "CSV_VERIFIED"}
        ):
            raise ValueError(f"Invalid manifest entry: {name}")
        yield name


def check_log(lines, files, run_id, *, require_pig=False):
    if not run_id:
        raise ValueError("AQ_RUN_ID is required")
    expected = {("hdfs", name) for name in files} | {("jdbc", None)}
    if require_pig:
        expected.update(("pig", name.removesuffix(".zip") + ".csv")
                        for name in files if name.startswith("hourly_"))
    observed = set()
    for number, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        entry = json.loads(line)
        if not isinstance(entry, dict):
            raise ValueError(f"Expected a JSON object on Flume line {number}")
        if (
            entry.get("run_id") == run_id
            and entry.get("job_id")
            and entry.get("status") == "SUCCESS"
        ):
            observed.add((entry.get("component"), entry.get("file_name")))
    missing = expected - observed
    if missing:
        raise ValueError(
            f"Run {run_id} is missing successful Flume jobs: "
            + ", ".join(sorted(f"{component}/{name or '-'}" for component, name in missing))
        )
    print(f"Flume: found {len(expected)} expected successful jobs for {run_id}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--flume", action="store_true", help="Read JSONL from stdin")
    args = parser.parse_args()
    scope = os.environ.get("AQ_SCOPE", "sample")
    try:
        files = list(selected_files(scope))
        if args.flume:
            check_log(sys.stdin, files, os.environ.get("AQ_RUN_ID"), require_pig=True)
        else:
            print(f"Manifest: {len(files)} verified entries for {scope}")
    except (AssertionError, KeyError, OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
