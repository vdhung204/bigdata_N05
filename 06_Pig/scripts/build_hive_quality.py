#!/usr/bin/env python3
"""Build the nine-column Hive handoff from Pig's detailed quality reports."""
import csv
import pathlib
import sys
from urllib.parse import quote


HEADER = [
    "file_name", "year", "parameter_code", "input_rows", "valid_rows",
    "reject_rows", "duplicate_candidates", "missing_by_column",
    "qualifier_counts",
]


def read_report(path: pathlib.Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        if not reader.fieldnames:
            raise ValueError(f"Empty report: {path}")
        rows = [
            row for row in reader
            if row and row.get(reader.fieldnames[0]) != reader.fieldnames[0]
        ]
    return rows


def encode_counts(counts: dict[str, int]) -> str:
    # Percent-encoding keeps each map in one Hive CSV field without quote rules.
    return ";".join(
        f"{quote(key, safe='')}={value}" for key, value in sorted(counts.items())
    )


def main() -> None:
    evidence, output = map(pathlib.Path, sys.argv[1:3])
    counts = read_report(evidence / "record_counts.csv")
    duplicates = read_report(evidence / "duplicate_summary.csv")
    if len(counts) != 1 or len(duplicates) != 1:
        raise ValueError("Hive summary requires one source file and one duplicate summary")
    record = counts[0]
    source_key = (record["source_file"], record["year"], record["parameter_code"])
    input_rows = int(record["input_rows"])
    valid_rows = int(record["valid_rows"])
    reject_rows = int(record["reject_rows"])
    if input_rows != valid_rows + reject_rows:
        raise ValueError("Pig record counts do not reconcile")

    missing: dict[str, int] = {}
    for row in read_report(evidence / "missing_by_column.csv"):
        if (row["source_file"], row["year"], row["parameter_code"]) != source_key:
            raise ValueError("Missing count belongs to another source")
        amount = int(row["missing_count"])
        if amount < 0 or amount > input_rows or row["column_name"] in missing:
            raise ValueError("Invalid or duplicate missing count")
        missing[row["column_name"]] = amount

    qualifiers: dict[str, int] = {}
    for row in read_report(evidence / "qualifier_counts.csv"):
        if (row["source_file"], row["year"], row["parameter_code"]) != source_key:
            raise ValueError("Qualifier count belongs to another source")
        amount = int(row["record_count"])
        if amount < 0 or row["qualifier"] in qualifiers:
            raise ValueError("Invalid or duplicate qualifier count")
        qualifiers[row["qualifier"]] = amount
    if sum(qualifiers.values()) != input_rows:
        raise ValueError("Qualifier counts do not sum to input rows")

    duplicate_candidates = int(duplicates[0]["duplicate_candidate_rows"])
    if duplicate_candidates < 0 or duplicate_candidates > input_rows:
        raise ValueError("Invalid duplicate candidate count")
    row = [
        pathlib.PurePosixPath(source_key[0]).name, source_key[1], source_key[2],
        input_rows, valid_rows, reject_rows, duplicate_candidates,
        encode_counts(missing), encode_counts(qualifiers),
    ]
    with output.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(HEADER)
        writer.writerow(row)
    print(f"HIVE_QUALITY_OK file={output} input_rows={input_rows}")


if __name__ == "__main__":
    main()
