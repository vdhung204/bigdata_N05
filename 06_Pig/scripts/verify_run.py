#!/usr/bin/env python3
"""Read Pig outputs back and reconcile rows against the stored report."""
import csv
import glob
import io
import pathlib
import subprocess
import sys


def rows(mode: str, pattern: str):
    if mode == "test":
        files = sorted(glob.glob(pattern))
        if not files:
            raise RuntimeError(f"No part files: {pattern}")
        for file in files:
            with open(file, encoding="utf-8", newline="") as fh:
                yield from csv.reader(fh)
    else:
        proc = subprocess.Popen(["hdfs", "dfs", "-cat", pattern], stdout=subprocess.PIPE)
        assert proc.stdout is not None
        with io.TextIOWrapper(proc.stdout, encoding="utf-8", newline="") as fh:
            yield from csv.reader(fh)
        if proc.wait() != 0:
            raise RuntimeError(f"HDFS cat failed: {pattern}")


def count(mode: str, root: str, name: str, expected_header: list[str]) -> int:
    result = 0
    for row in rows(mode, f"{root}/{name}/part-*"):
        if row == expected_header:
            continue
        if len(row) != len(expected_header):
            raise ValueError(f"{name}: expected {len(expected_header)} fields, found {len(row)}")
        if name == "reject" and not row[-1]:
            raise ValueError("Reject row has no reason")
        result += 1
    return result


def main() -> None:
    mode, root, evidence = sys.argv[1:4]
    evidence = pathlib.Path(evidence)
    with (evidence / "record_counts.csv").open(encoding="utf-8", newline="") as fh:
        report = next(csv.DictReader(fh))
    curated_header = [
        "state_code", "county_code", "site_num", "poc",
        "latitude", "longitude", "datum", "parameter_name", "date_local",
        "time_local", "date_gmt", "time_gmt", "sample_measurement",
        "units_of_measure", "mdl", "uncertainty", "qualifier", "method_type",
        "method_code", "method_name", "state_name", "county_name",
        "date_of_last_change",
    ]
    reject_header = curated_header[:3] + ["parameter_code"] + curated_header[3:] + [
        "extra_column", "source_file", "source_year", "source_parameter_code",
        "reject_reason",
    ]
    valid = count(mode, root, "curated", curated_header)
    reject = count(mode, root, "reject", reject_header)
    input_rows = int(report["input_rows"])
    if valid != int(report["valid_rows"]) or reject != int(report["reject_rows"]):
        raise ValueError("Read-back counts differ from quality report")
    if input_rows != valid + reject:
        raise ValueError("Input count does not reconcile")
    text = (
        f"input_rows={input_rows}\nvalid_rows={valid}\nreject_rows={reject}\n"
        f"reconciled={input_rows == valid + reject}\n"
        f"curated_columns={len(curated_header)}\nreject_columns={len(reject_header)}\n"
    )
    (evidence / "row_count_reconciliation.txt").write_text(text, encoding="utf-8")
    print(text, end="")


if __name__ == "__main__":
    main()
