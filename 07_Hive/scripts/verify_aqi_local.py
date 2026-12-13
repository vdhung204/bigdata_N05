#!/usr/bin/env python3
"""TV4 local verification on the 3 JDBC CSVs (sites, monitors, daily AQI).

Validates row counts, primary keys, and independently computes consecutive-day
AQI attention episodes (AQI >= 101) per state_code + county_code so TV4 can
cross-check Hive's aqi_attention_events table 1-to-1 with source CSV rows.
"""

import argparse
import csv
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path


EXPECTED_JDBC = {
    "aqs_sites.csv": (20994, 28, ("state_code", "county_code", "site_number")),
    "aqs_monitors.csv": (
        370090,
        32,
        ("state_code", "county_code", "site_number", "parameter_code", "poc"),
    ),
    "daily_aqi_by_county.csv": (
        1955380,
        10,
        ("state_code", "county_code", "aqi_date"),
    ),
}


def verify_csv(path: Path, expected_rows: int, expected_cols: int, key_cols: tuple[str, ...]):
    seen_keys = set()
    rows = 0
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        header = reader.fieldnames or []
        if len(header) != expected_cols:
            raise ValueError(f"{path.name}: expected {expected_cols} columns, got {len(header)}")
        for row in reader:
            rows += 1
            if None in row or any(value is None for value in row.values()):
                raise ValueError(f"{path.name}: wrong column count at data row {rows}")
            key = tuple(row[k].strip() for k in key_cols)
            if any(not part for part in key):
                raise ValueError(f"{path.name}: empty key at data row {rows}: {key}")
            if key in seen_keys:
                raise ValueError(f"{path.name}: duplicate key {key}")
            seen_keys.add(key)
    if rows != expected_rows:
        raise ValueError(f"{path.name}: expected {expected_rows} rows, got {rows}")
    print(f"[PASS] {path.name}: {rows:,} rows, {expected_cols} cols, unique keys verified.")


def compute_aqi_events(daily_aqi_path: Path, threshold: int = 101):
    by_county = defaultdict(list)
    with daily_aqi_path.open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            aqi_str = row["aqi"].strip()
            if not aqi_str:
                continue
            aqi_val = int(aqi_str)
            if aqi_val < threshold:
                continue
            d = date.fromisoformat(row["aqi_date"].strip())
            county_key = (row["state_code"].strip(), row["county_code"].strip())
            by_county[county_key].append(
                (
                    d,
                    aqi_val,
                    row["state_name"].strip(),
                    row["county_name"].strip(),
                    row["category"].strip(),
                    row["defining_parameter"].strip(),
                    row["defining_site"].strip(),
                )
            )

    events = []
    for (state_code, county_code), items in by_county.items():
        items.sort(key=lambda x: x[0])
        episode = [items[0]]
        for item in items[1:]:
            if item[0] == episode[-1][0] + timedelta(days=1):
                episode.append(item)
            else:
                events.append(summarize_episode(state_code, county_code, episode))
                episode = [item]
        events.append(summarize_episode(state_code, county_code, episode))

    events.sort(key=lambda e: (-e["max_aqi"], -e["duration_days"], e["date_start"]))
    return events


def summarize_episode(state_code: str, county_code: str, episode: list):
    date_start = episode[0][0]
    date_end = episode[-1][0]
    peak = max(episode, key=lambda x: (x[1], -x[0].toordinal()))
    max_aqi = peak[1]
    if max_aqi > 200:
        band = "201+ (Very Unhealthy/Hazardous - Internal)"
    elif max_aqi >= 151:
        band = "151-200 (Unhealthy - Internal)"
    else:
        band = "101-150 (USG - Internal)"

    return {
        "event_id": f"{state_code}_{county_code}_{date_start:%Y%m%d}_{date_end:%Y%m%d}",
        "state_code": state_code,
        "state_name": episode[-1][2],
        "county_code": county_code,
        "county_name": episode[-1][3],
        "date_start": date_start.isoformat(),
        "date_end": date_end.isoformat(),
        "duration_days": len(episode),
        "max_aqi": max_aqi,
        "avg_aqi": round(sum(x[1] for x in episode) / len(episode), 2),
        "max_category": peak[4],
        "days_101_150": sum(1 for x in episode if 101 <= x[1] <= 150),
        "days_151_200": sum(1 for x in episode if 151 <= x[1] <= 200),
        "days_over_200": sum(1 for x in episode if x[1] > 200),
        "severity_band": band,
        "peak_date": peak[0].isoformat(),
        "peak_defining_parameter": peak[5],
        "peak_defining_site": peak[6],
    }


def write_events(events: list[dict], out_dir: Path):
    out_dir.mkdir(parents=True, exist_ok=True)
    fields = list(events[0].keys()) if events else []
    full_path = out_dir / "aqi_events_reference.csv"
    with full_path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(events)

    # Pick 5 diverse events: top max AQI, longest duration, multi-day >=151, single-day, etc.
    sample = []
    if events:
        sample.append(events[0])
        longest = max(events, key=lambda e: (e["duration_days"], e["max_aqi"]))
        if longest not in sample:
            sample.append(longest)
        for e in events:
            if len(sample) >= 5:
                break
            if e not in sample and e["state_code"] not in {s["state_code"] for s in sample}:
                sample.append(e)
        for e in events:
            if len(sample) >= 5:
                break
            if e not in sample:
                sample.append(e)

    sample_path = out_dir / "aqi_sample_5_events_reference.csv"
    with sample_path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(sample)

    print(f"[PASS] Computed {len(events):,} AQI attention events (AQI >= 101).")
    print(f"       Full reference: {full_path}")
    print(f"       5-event sample: {sample_path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-dir",
        type=Path,
        required=True,
        help="Directory containing extracted aqs_sites.csv, aqs_monitors.csv, daily_aqi_by_county.csv",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path(__file__).resolve().parents[2] / "11_Results" / "tv4_local_check",
        help="Output directory for local AQI verification CSVs",
    )
    parser.add_argument("--hive-events", type=Path, help="Beeline TSV from 08_verify_aqi_events.hql")
    args = parser.parse_args()

    for fname, (exp_rows, exp_cols, keys) in EXPECTED_JDBC.items():
        verify_csv(args.input_dir / fname, exp_rows, exp_cols, keys)

    events = compute_aqi_events(args.input_dir / "daily_aqi_by_county.csv")
    write_events(events, args.out_dir)
    if args.hive_events:
        verify_hive_events(args.hive_events, events)


def verify_hive_events(path: Path, events: list[dict]):
    fields = (
        "event_id", "date_start", "date_end", "duration_days", "max_aqi",
        "days_101_150", "days_151_200", "days_over_200", "peak_date",
        "peak_defining_parameter", "peak_defining_site",
    )
    expected = {event["event_id"]: event for event in events}
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle, delimiter="\t", quoting=csv.QUOTE_NONE)
        if tuple(reader.fieldnames or ()) != fields:
            raise ValueError(f"{path.name}: unexpected Hive TSV header {reader.fieldnames}")
        for row in reader:
            event_id = row["event_id"]
            if event_id not in expected:
                raise ValueError(f"Unexpected or duplicate Hive event: {event_id}")
            reference = expected.pop(event_id)
            for field in fields[1:]:
                value = row[field]
                actual = "" if value == "NULL" else value
                if actual != str(reference[field]):
                    raise ValueError(f"{event_id} {field}: Hive={value!r}, CSV={reference[field]!r}")
    if expected:
        raise ValueError(f"Hive is missing {len(expected)} reference events, including {next(iter(expected))}")
    print(f"[PASS] Matched {len(events):,} Hive events with the Daily AQI CSV reference.")


if __name__ == "__main__":
    main()
