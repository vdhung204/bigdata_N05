"""Inventory and profile local EPA AQS hourly ZIP files for TV1."""

import argparse
import csv
import hashlib
import io
import math
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import date, time
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZipFile


DATA_ROOT = Path(__file__).resolve().parents[1] / "data" / "EPA_AQS"
AIRDATA = "https://aqs.epa.gov/aqsweb/airdata"
CODES = ("44201", "42401", "42101", "42602", "88101", "81102")
YEARS = range(2020, 2026)
KEY_FIELDS = (
    "State Code", "County Code", "Site Num", "Parameter Code", "POC",
    "Date Local", "Time Local", "Method Code",
)
NUMERIC_FIELDS = ("Latitude", "Longitude", "Sample Measurement", "MDL", "Uncertainty")
DATE_FIELDS = ("Date Local", "Date GMT", "Date of Last Change")
TIME_FIELDS = ("Time Local", "Time GMT")
REQUIRED_HEADER = {*KEY_FIELDS, *NUMERIC_FIELDS, *DATE_FIELDS, *TIME_FIELDS,
                   "Units of Measure", "Qualifier"}
UPSERT_KEY = """
    INSERT INTO observations (key) VALUES (?)
    ON CONFLICT (key) DO UPDATE SET occurrences = occurrences + 1
"""


@lru_cache(maxsize=32_768)
def valid_date(value):
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


@lru_cache(maxsize=4_096)
def valid_time(value):
    try:
        parsed = time.fromisoformat(value)
        return parsed.strftime("%H:%M") == value or parsed.strftime("%H:%M:%S") == value
    except ValueError:
        return False


def read_header(reader):
    header = next(reader, [])
    if len(set(header)) != len(header) or not REQUIRED_HEADER.issubset(header):
        raise ValueError("Missing required CSV columns or duplicate header names")
    return header


def profile_hourly(stream, connection, code, year):
    reader = csv.reader(stream, strict=True)
    header = read_header(reader)
    index = {name: position for position, name in enumerate(header)}
    key_indexes = [index[name] for name in KEY_FIELDS]
    numeric_indexes = [index[name] for name in NUMERIC_FIELDS]
    date_indexes = [index[name] for name in DATE_FIELDS]
    time_indexes = [index[name] for name in TIME_FIELDS]
    missing = [0] * len(header)
    invalid = Counter()
    qualifiers = Counter()
    units = Counter()
    totals = Counter()
    batch = []
    qualifier_index = index["Qualifier"]
    unit_index = index["Units of Measure"]
    parameter_index = index["Parameter Code"]
    local_date_index = index["Date Local"]
    latitude_index, longitude_index = numeric_indexes[:2]
    expected_year = str(year)

    for row in reader:
        totals["records"] += 1
        if len(row) != len(header):
            totals["wrong_column_count"] += 1
            continue

        totals["records_with_expected_columns"] += 1
        for position, value in enumerate(row):
            if not value or value.isspace():
                missing[position] += 1

        qualifiers[row[qualifier_index].strip()] += 1
        units[row[unit_index].strip()] += 1
        if row[parameter_index] != code:
            totals["unexpected_parameter"] += 1
        if row[local_date_index] and row[local_date_index][:4] != expected_year:
            totals["unexpected_local_year"] += 1

        outside_bounds = False
        for position in numeric_indexes:
            value = row[position]
            if not value.strip():
                continue
            try:
                number = float(value)
                if not math.isfinite(number):
                    raise ValueError
            except ValueError:
                invalid[header[position]] += 1
                continue

            if position == latitude_index and not -90 <= number <= 90:
                outside_bounds = True
            if position == longitude_index and not -180 <= number <= 180:
                outside_bounds = True
        if outside_bounds:
            totals["coordinate_out_of_range"] += 1

        for position in date_indexes:
            if row[position].strip() and not valid_date(row[position]):
                invalid[header[position]] += 1
        for position in time_indexes:
            if row[position].strip() and not valid_time(row[position]):
                invalid[header[position]] += 1

        key_parts = [row[position].strip() for position in key_indexes]
        if not all(key_parts):
            totals["incomplete_duplicate_key"] += 1
            continue
        # Delimit EPA codes and ISO date/time components without converting codes to numbers.
        batch.append(("\x1f".join(key_parts),))
        if len(batch) == 20_000:
            connection.executemany(UPSERT_KEY, batch)
            batch.clear()

    connection.executemany(UPSERT_KEY, batch)
    groups, extra_rows = connection.execute(
        "SELECT COUNT(*), COALESCE(SUM(occurrences - 1), 0) "
        "FROM observations WHERE occurrences > 1"
    ).fetchone()
    totals["duplicate_key_groups"] = groups
    totals["duplicate_extra_rows"] = extra_rows
    totals["rows_with_qualifier"] = sum(qualifiers.values()) - qualifiers[""]
    return totals, list(zip(header, missing)), invalid, qualifiers, units


def inspect_zip(path, code, year, encoding, zip_only=False):
    with path.open("rb") as source:
        checksum = hashlib.file_digest(source, "sha256").hexdigest()
    with ZipFile(path) as archive:
        members = [member for member in archive.infolist()
                   if not member.is_dir() and member.filename.lower().endswith(".csv")]
        if len(members) != 1 or not members[0].file_size:
            raise ValueError("Expected one nonempty CSV in the ZIP")
        if zip_only:
            if archive.testzip() is not None:
                raise BadZipFile("CSV failed ZIP integrity verification")
            with archive.open(members[0]) as source:
                with io.TextIOWrapper(source, encoding=encoding, newline="") as stream:
                    read_header(csv.reader(stream, strict=True))
            return checksum, None
        with TemporaryDirectory(prefix="epa-aqs-") as scratch:
            with closing(sqlite3.connect(Path(scratch) / "keys.sqlite")) as connection:
                connection.execute("PRAGMA journal_mode = OFF")
                connection.execute("PRAGMA synchronous = OFF")
                connection.execute(
                    "CREATE TABLE observations (key TEXT PRIMARY KEY, "
                    "occurrences INTEGER NOT NULL DEFAULT 1) WITHOUT ROWID"
                )
                with archive.open(members[0]) as source:
                    with io.TextIOWrapper(source, encoding=encoding, newline="") as stream:
                        results = profile_hourly(stream, connection, code, year)
                if not results[0]["records"]:
                    raise ValueError("CSV contains a header but no data")
    return checksum, results


def write_csv(path, header, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(header)
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=DATA_ROOT)
    parser.add_argument("--output", type=Path, help="Defaults to <data-root>/validation")
    parser.add_argument("--encoding", default="utf-8-sig", help="Encoding of the source CSV")
    parser.add_argument("--zip-only", action="store_true",
                        help="Verify ZIP integrity and CSV headers without profiling individual rows")
    parser.add_argument("--sample", nargs=2, metavar=("CODE", "YEAR"),
                        help="Inspect a single hourly ZIP from the project scope")
    args = parser.parse_args()
    pairs = [(code, year) for year in YEARS for code in CODES]
    default_output = args.data_root / "validation"
    if args.sample:
        selected = [pair for pair in pairs if [pair[0], str(pair[1])] == args.sample]
        if not selected:
            parser.error("--sample requires an in-scope EPA parameter code and year")
        pairs = selected
        default_output = default_output / f"sample_{args.sample[0]}_{args.sample[1]}"
    output = args.output or default_output
    output.mkdir(parents=True, exist_ok=True)
    manifest_path = output / "manifest_hourly.csv"
    download_dates = {}
    if manifest_path.is_file():
        with manifest_path.open(encoding="utf-8-sig", newline="") as source:
            for row in csv.DictReader(source):
                if row.get("downloaded_at") and row.get("sha256"):
                    download_dates[(row["file_name"], row["sha256"])] = row["downloaded_at"]

    manifest, summary, columns, qualifier_rows, unit_rows, missing_files = [], [], [], [], [], []
    summary_fields = (
        "records", "records_with_expected_columns", "wrong_column_count",
        "unexpected_parameter", "unexpected_local_year", "coordinate_out_of_range",
        "rows_with_qualifier", "incomplete_duplicate_key", "duplicate_key_groups",
        "duplicate_extra_rows",
    )

    for code, year in pairs:
        name = f"hourly_{code}_{year}.zip"
        path = args.data_root / "downloads" / name
        url = f"{AIRDATA}/{name}"
        identity = (name, code, year)
        if not path.is_file():
            missing_files.append((*identity, url))
            continue

        size = path.stat().st_size
        print(f"Checking {name} ({size:,} bytes)...", flush=True)
        try:
            checksum, profile = inspect_zip(
                path, code, year, args.encoding, args.zip_only
            )
        except (OSError, BadZipFile, ValueError, csv.Error, RuntimeError) as error:
            manifest.append((*identity, url, size, "", "", "ERROR", str(error)))
            print(f"  ERROR: {error}", flush=True)
            continue

        status = "ZIP_VERIFIED" if args.zip_only else "SCANNED"
        downloaded_at = download_dates.get((name, checksum), "")
        manifest.append((*identity, url, size, checksum, downloaded_at, status, ""))
        if args.zip_only:
            continue
        counts, missing, invalid, qualifiers, units = profile
        summary.append((*identity, *(counts[field] for field in summary_fields)))
        columns.extend((*identity, field, count, invalid[field]) for field, count in missing)
        qualifier_rows.extend((*identity, value, count) for value, count in qualifiers.most_common())
        unit_rows.extend((*identity, value, count) for value, count in units.most_common())
        print(f"  {counts['records']:,} records", flush=True)

    source_fields = ("file_name", "parameter_code", "year")
    write_csv(manifest_path,
              (*source_fields, "source_url", "size_bytes", "sha256", "downloaded_at", "status", "error"),
              manifest)
    write_csv(output / "missing_hourly.csv", (*source_fields, "source_url"), missing_files)
    if args.zip_only:
        verified = [row for row in manifest if row[7] == "ZIP_VERIFIED"]
        print(f"Verified {len(verified)}/{len(pairs)} expected ZIPs. "
              f"Missing: {len(missing_files)}. Errors: {len(manifest) - len(verified)}. "
              f"Verified ZIP bytes: {sum(row[4] for row in verified):,}.")
        print(f"Reports: {output.resolve()}", flush=True)
        return 0 if len(verified) == len(pairs) else 1
    write_csv(output / "summary.csv", (*source_fields, *summary_fields), summary)
    write_csv(output / "column_quality.csv",
              (*source_fields, "column", "missing", "invalid_type"), columns)
    write_csv(output / "qualifiers.csv", (*source_fields, "qualifier", "records"), qualifier_rows)
    write_csv(output / "units.csv", (*source_fields, "unit", "records"), unit_rows)

    print(f"Scanned {len(summary)}/{len(pairs)} expected files. "
          f"Missing: {len(missing_files)}. Errors: {len(manifest) - len(summary)}. "
          f"Scanned ZIP bytes: {sum(row[4] for row in manifest if row[7] == 'SCANNED'):,}.")
    print(f"Reports: {output.resolve()}", flush=True)
    return 1 if len(summary) != len(manifest) or not summary else 0


if __name__ == "__main__":
    raise SystemExit(main())
