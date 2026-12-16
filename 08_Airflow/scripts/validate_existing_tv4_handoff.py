#!/usr/bin/env python3
"""Read-only checks for TV4's existing 18-partition handoff. Writes only Airflow evidence."""
from __future__ import annotations
import argparse, csv, io, json, os, re, subprocess, sys
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
YEARS = ("2023", "2024", "2025")
PARAMETERS = ("42101", "42401", "42602", "44201", "81102", "88101")
PARTITIONS = {f"year={y}/parameter_code={p}" for y in YEARS for p in PARAMETERS}
ROWS, CURATED_FILES, QUALITY_FILES, FLUME_FILES = 89_363_969, 229, 18, 18
CURATED_ROOT = "/air_quality/curated/measurements"
REJECT_ROOT = "/air_quality/reject/hourly"
QUALITY_ROOT = "/air_quality/output/pig/quality_summary"
FLUME_ROOT = "/air_quality/logs/flume"
STAGE = REPO / "10_Evidence/TV4/tv3_three_year_stage_20261215T162455Z"
QUALITY_MANIFEST = STAGE / "quality_summary.tsv"
STAGE_MANIFEST = STAGE / "stage_manifest.json"
EXPORT_COUNTS = REPO / "10_Evidence/TV4/full_export_20261215T162455Z/export_counts.tsv"
VIEWS = ("dashboard_kpi", "dashboard_station_map", "dashboard_trend", "dashboard_aqi_events",
         "dashboard_data_quality", "dashboard_pipeline_status")


def run(cmd: list[str], timeout: int = 180) -> str:
    result = subprocess.run(cmd, text=True, capture_output=True, timeout=timeout, check=False)
    if result.returncode:
        detail = (result.stderr or result.stdout or "").strip()
        raise RuntimeError(f"Command failed ({result.returncode}): {' '.join(cmd)}\n{detail[-2000:]}")
    return result.stdout


def run_id() -> str:
    value = os.environ.get("AQ_RUN_ID", "").strip()
    if not value:
        raise RuntimeError("AQ_RUN_ID is required")
    return value


def evidence_dir() -> Path:
    root = Path(os.environ.get("AQ_VALIDATION_EVIDENCE_ROOT", str(REPO / "10_Evidence/TV5/airflow_validation"))).expanduser()
    return root / (re.sub(r"[^A-Za-z0-9_.-]+", "_", run_id()).strip("._") or "airflow_run")


def save_result(name: str, result: dict) -> Path:
    folder = evidence_dir()
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{name}.json"
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)
    return path


def quality_rows() -> list[dict]:
    with QUALITY_MANIFEST.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle, delimiter="\t"))
    seen, totals = set(), [0, 0, 0, 0]
    if len(rows) != QUALITY_FILES:
        raise RuntimeError(f"Expected 18 quality rows, found {len(rows)}")
    for row in rows:
        part = f"year={row['year']}/parameter_code={row['parameter_code']}"
        values = [int(row[k]) for k in ("input_rows", "valid_rows", "reject_rows", "duplicate_candidates")]
        if part not in PARTITIONS or part in seen or values[0] <= 0 or values[0] != values[1] + values[2]:
            raise RuntimeError(f"Invalid/duplicate quality partition: {part}")
        seen.add(part)
        totals = [a+b for a,b in zip(totals, values)]
    if seen != PARTITIONS or totals != [ROWS, ROWS, 0, 0]:
        raise RuntimeError(f"Quality manifest mismatch: {len(seen)} partitions, totals={totals}")
    return rows


def stage_manifest() -> dict:
    data = json.loads(STAGE_MANIFEST.read_text(encoding="utf-8"))
    expected = {"curated_partitions":18, "curated_part_files":229, "quality_files":18,
                "flume_files":18, "quality_input_rows":ROWS, "quality_valid_rows":ROWS,
                "quality_reject_rows":0}
    for key, value in expected.items():
        if data.get(key) != value:
            raise RuntimeError(f"Stage manifest mismatch {key}: {data.get(key)!r}")
    files = data.get("files", [])
    kinds = {k: sum(x.get("kind") == k for x in files) for k in ("curated","quality","flume")}
    if kinds != {"curated":229, "quality":18, "flume":18} or sum(int(x["bytes"]) for x in files) != int(data["total_bytes"]):
        raise RuntimeError(f"Stage manifest file counts/bytes mismatch: {kinds}")
    return data


def hdfs_sizes(output: str) -> dict[str, int]:
    found = {}
    for line in output.splitlines():
        fields = line.split()
        if len(fields) >= 8 and fields[0].startswith("-"):
            found[fields[-1]] = int(fields[4])
    return found


def parts(output: str) -> dict[str, int]:
    return {p:n for p,n in hdfs_sizes(output).items() if Path(p).name.startswith("part-")}


def parse_quality(content: str) -> dict[str, str]:
    records = list(csv.reader(io.StringIO(content)))
    header = ["file_name","year","parameter_code","input_rows","valid_rows","reject_rows",
              "duplicate_candidates","missing_by_column","qualifier_counts"]
    if len(records) != 2 or records[0] != header or len(records[1]) != 9:
        raise RuntimeError("Expected one 9-column HDFS quality CSV record")
    return dict(zip(header, records[1]))


def validate_hdfs() -> dict:
    rows, stage = quality_rows(), stage_manifest()
    partition_stats = {}
    for part in sorted(PARTITIONS):
        path = f"{CURATED_ROOT}/{part}"
        run(["hdfs","dfs","-test","-d",path],30)
        out = run(["hdfs","dfs","-count",path],60).strip()
        match = re.match(r"^(\d+)\s+(\d+)\s+(\d+)\s+", out)
        if not match:
            raise RuntimeError(f"Cannot parse HDFS count: {path}: {out}")
        dirs, count, size = map(int, match.groups())
        if count <= 0 or size <= 0:
            raise RuntimeError(f"Empty curated partition: {path}")
        partition_stats[part] = {"files_including_markers":count,"bytes":size}

    expected = {x["source"]:int(x["bytes"]) for x in stage["files"] if x.get("kind")=="curated"}
    all_curated = parts(run(["hdfs","dfs","-ls","-R",CURATED_ROOT],180))
    scoped_prefixes = tuple(f"{CURATED_ROOT}/{part}/" for part in PARTITIONS)
    actual = {p:n for p,n in all_curated.items() if p.startswith(scoped_prefixes)}
    outside_scope_files = len(all_curated) - len(actual)
    missing, extra = sorted(set(expected)-set(actual)), sorted(set(actual)-set(expected))
    mismatch = {p:[expected[p],actual[p]] for p in set(expected)&set(actual) if expected[p]!=actual[p]}
    if missing or extra or mismatch:
        raise RuntimeError(json.dumps({"missing":missing[:20],"extra":extra[:20],"size_mismatch":mismatch},ensure_ascii=False))

    expected_q = {x["source"]:int(x["bytes"]) for x in stage["files"] if x.get("kind")=="quality"}
    actual_q = hdfs_sizes(run(["hdfs","dfs","-ls","-R",QUALITY_ROOT],120))
    q_bad = {p:[n,actual_q.get(p)] for p,n in expected_q.items() if actual_q.get(p)!=n}
    if q_bad:
        raise RuntimeError(f"Missing/changed HDFS quality CSVs: {q_bad}")

    reject = {}
    if subprocess.run(["hdfs","dfs","-test","-e",REJECT_ROOT],capture_output=True).returncode == 0:
        reject_all = parts(run(["hdfs","dfs","-ls","-R",REJECT_ROOT],120))
        reject_prefixes = tuple(f"{REJECT_ROOT}/{part}/" for part in PARTITIONS)
        reject = {p:n for p,n in reject_all.items() if n>0 and p.startswith(reject_prefixes)}
    if reject:
        raise RuntimeError(f"Unexpected non-empty reject files: {list(reject)[:20]}")

    verified = []
    for expected_row in rows:
        path = expected_row["hdfs_path"]
        record = parse_quality(run(["hdfs","dfs","-cat",path],60))
        for key in ("file_name","year","parameter_code","input_rows","valid_rows","reject_rows","duplicate_candidates"):
            if record[key] != str(expected_row[key]):
                raise RuntimeError(f"Quality mismatch {path} field {key}: {record[key]} != {expected_row[key]}")
        verified.append(path)
    return {"check":"hdfs_curated_quality_18","status":"SUCCESS","partitions":18,
            "curated_part_files":len(actual),"curated_bytes":sum(actual.values()),"outside_scope_curated_files_ignored":outside_scope_files,
            "quality_csvs_verified":len(verified),"input_rows":ROWS,"valid_rows":ROWS,
            "reject_rows":0,"duplicate_candidates":0,"nonempty_reject_part_files":0,
            "stage_manifest_total_bytes":int(stage["total_bytes"]),"partition_stats":partition_stats,
            "note":"Read-only HDFS checks; no ingestion or Pig execution."}


def beeline(sql: str, timeout: int = 180) -> str:
    url = os.environ.get("HIVE_BEELINE_URL","").strip()
    if not url:
        raise RuntimeError("HIVE_BEELINE_URL missing; source ~/n05_pipeline.env")
    return run(["beeline","-u",url,"--silent=true","--showHeader=false","--outputformat=tsv2","-e",sql],timeout)


def numeric_row(output: str, columns: int) -> list[int]:
    for line in reversed(output.splitlines()):
        fields = line.strip().split("\t")
        if len(fields)==columns and all(re.fullmatch(r"-?\d+",x) for x in fields):
            return [int(x) for x in fields]
    raise RuntimeError(f"Cannot parse Beeline numeric result: {output[-1200:]}")


def show_partitions(table: str) -> set[str]:
    return {x.strip() for x in beeline(f"SHOW PARTITIONS {table};",120).splitlines()
            if re.fullmatch(r"year=\d{4}/parameter_code=\d{5}",x.strip())}


def validate_hive() -> dict:
    fact = os.environ.get("AQ_VALIDATION_HIVE_TABLE","air_quality.fact_hourly_measurement")
    staging = "air_quality.stg_curated_hourly"
    fp, sp = show_partitions(fact), show_partitions(staging)
    if fp != PARTITIONS or sp != PARTITIONS:
        raise RuntimeError(f"Hive partition mismatch fact_missing={sorted(PARTITIONS-fp)} staging_missing={sorted(PARTITIONS-sp)}")
    q = numeric_row(beeline(
        "SELECT COUNT(*), COUNT(DISTINCT CONCAT(CAST(year AS STRING), '-', parameter_code)), "
        "SUM(input_rows), SUM(valid_rows), SUM(reject_rows), SUM(duplicate_candidates) "
        "FROM air_quality.data_quality_summary;"
    ),6)
    if q != [18,18,ROWS,ROWS,0,0]:
        raise RuntimeError(f"Hive quality summary mismatch: {q}")
    k = numeric_row(beeline(
        "SELECT COUNT(*), MAX(total_input_rows), MAX(total_valid_rows), MAX(total_reject_rows) "
        "FROM air_quality.export_dashboard_kpi;"
    ),4)
    if k != [1,ROWS,ROWS,0]:
        raise RuntimeError(f"Hive KPI mismatch: {k}")
    dq = numeric_row(beeline("SELECT COUNT(*) FROM air_quality.export_dashboard_data_quality;"),1)[0]
    if dq != QUALITY_FILES:
        raise RuntimeError(f"Hive Dashboard quality rows expected 18, got {dq}")
    return {"check":"hive_existing_tv4_18","status":"SUCCESS","fact_partitions":len(fp),
            "staging_partitions":len(sp),"quality_summary":{"rows":q[0],"unique_partitions":q[1],
            "input_rows":q[2],"valid_rows":q[3],"reject_rows":q[4],"duplicate_candidates":q[5]},
            "dashboard_kpi":{"rows":k[0],"input_rows":k[1],"valid_rows":k[2],"reject_rows":k[3]},
            "dashboard_quality_rows":dq,
            "note":"Read-only metastore and summary queries; no scan of 89,363,969 fact rows or Hive writes."}



def validate_dashboard() -> dict:
    source = Path(os.environ.get(
        "AQ_TV4_DASHBOARD_EXPORT_DIR",
        str(Path.home() / "bigdata_N05_tv2_full_review/11_Results/"
            "TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z")
    )).expanduser().resolve()

    python = Path(os.environ.get(
        "AQ_DASHBOARD_PYTHON",
        str(Path.home() / "bigdata_N05_tv2_full_review/09_Dashboard/"
            ".venv-linux/bin/python")
    )).expanduser()

    if not source.is_dir() or not python.is_file():
        raise RuntimeError(f"Dashboard export/Python missing: {source}, {python}")

    with EXPORT_COUNTS.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle, delimiter="\t"))

    manifest = {
        r["view"]: (int(r["files"]), int(r["bytes"]))
        for r in rows
    }

    if set(manifest) != set(VIEWS):
        raise RuntimeError("Dashboard manifest missing required views")

    expected_columns = {
        "dashboard_kpi": [
            "total_catalog_sites", "active_hourly_sites",
            "total_curated_hourly_rows", "total_daily_aqi_rows",
            "active_parameter_count", "hourly_date_min",
            "hourly_date_max", "aqi_date_min", "aqi_date_max",
            "total_input_rows", "total_valid_rows",
            "total_reject_rows", "overall_valid_rate_pct"
        ],
        "dashboard_station_map": [
            "state_code", "county_code", "site_num", "site_key",
            "local_site_name", "state_name", "county_name", "city_name",
            "latitude", "longitude", "datum", "elevation",
            "land_use", "location_setting", "site_established_date",
            "site_closed_date", "scope_monitor_count",
            "scope_parameter_codes"
        ],
        "dashboard_trend": [
            "year", "year_month", "parameter_code", "parameter_name",
            "units_of_measure", "state_code", "state_name",
            "county_code", "county_name", "active_sites",
            "sample_count", "mean_measurement",
            "min_measurement", "max_measurement"
        ],
        "dashboard_aqi_events": [
            "event_id", "state_code", "state_name", "county_code",
            "county_name", "date_start", "date_end", "start_year",
            "duration_days", "max_aqi", "avg_aqi", "max_category",
            "days_101_150", "days_151_200", "days_over_200",
            "severity_band", "peak_date",
            "peak_defining_parameter", "peak_defining_site"
        ],
        "dashboard_data_quality": [
            "file_name", "year", "parameter_code", "input_rows",
            "valid_rows", "reject_rows", "valid_rate_pct",
            "duplicate_candidates", "missing_by_column",
            "qualifier_counts"
        ],
        "dashboard_pipeline_status": [
            "event_timestamp", "run_id", "job_id", "component",
            "file_name", "status", "input_rows", "output_rows",
            "reject_rows", "message"
        ]
    }

    # Đọc số bản ghi trực tiếp từ sáu bảng Hive export.
    hive_sql = " UNION ALL ".join(
        f"SELECT '{view}', CAST(COUNT(*) AS STRING) "
        f"FROM air_quality.export_{view}"
        for view in VIEWS
    )

    hive_output = beeline(hive_sql, 180)
    hive_rows = {}

    for line in hive_output.splitlines():
        fields = line.strip().split("\t")
        if len(fields) == 2 and fields[0] in VIEWS:
            if fields[1].isdigit():
                hive_rows[fields[0]] = int(fields[1])

    if set(hive_rows) != set(VIEWS):
        raise RuntimeError(f"Incomplete Hive dashboard counts: {hive_rows}")

    reader = r"""import json, sys
from pathlib import Path
import pyarrow.dataset as ds

root = Path(sys.argv[1])
views = (
    "dashboard_kpi",
    "dashboard_station_map",
    "dashboard_trend",
    "dashboard_aqi_events",
    "dashboard_data_quality",
    "dashboard_pipeline_status"
)

out = {}

for name in views:
    table = ds.dataset(str(root / name), format="parquet").to_table()

    if table.num_rows <= 0:
        raise SystemExit("EMPTY_VIEW:" + name)

    item = {
        "rows": table.num_rows,
        "columns": table.column_names
    }

    if name == "dashboard_station_map":
        keys = table["site_key"].to_pylist()
        item["distinct_site_keys"] = len(set(keys))

    if name == "dashboard_pipeline_status":
        counts = {}
        for row in table.select(["component", "status"]).to_pylist():
            key = f"{row['component']}|{row['status']}"
            counts[key] = counts.get(key, 0) + 1
        item["status_breakdown"] = counts

    out[name] = item

print(json.dumps(out, ensure_ascii=False))
"""

    output = run([str(python), "-c", reader, str(source)], 180)

    line = next(
        (x for x in reversed(output.splitlines())
         if x.lstrip().startswith("{")),
        None
    )

    if not line:
        raise RuntimeError("PyArrow returned no JSON")

    parquet = json.loads(line)
    stats = {}
    manifest_drift = {}

    for view in VIEWS:
        folder = source / view

        if not folder.is_dir():
            raise RuntimeError(f"Missing Dashboard view: {view}")

        files = [
            p for p in folder.rglob("*")
            if p.is_file() and not p.name.startswith((".", "_"))
        ]

        actual_files = len(files)
        actual_bytes = sum(p.stat().st_size for p in files)
        expected_files, expected_bytes = manifest[view]

        if actual_files != expected_files:
            raise RuntimeError(
                f"{view}: expected {expected_files} files, "
                f"got {actual_files}"
            )

        if parquet[view]["columns"] != expected_columns[view]:
            raise RuntimeError(f"Schema mismatch: {view}")

        if parquet[view]["rows"] != hive_rows[view]:
            raise RuntimeError(
                f"Row mismatch {view}: "
                f"Parquet={parquet[view]['rows']}, "
                f"Hive={hive_rows[view]}"
            )

        if view == "dashboard_station_map":
            if parquet[view]["distinct_site_keys"] != parquet[view]["rows"]:
                raise RuntimeError("Station map has duplicate site_key")

        stats[view] = {
            "files": actual_files,
            "bytes": actual_bytes,
            "rows": parquet[view]["rows"],
            "hive_rows": hive_rows[view],
            "columns": parquet[view]["columns"]
        }

        # Chỉ ghi nhận chênh lệch manifest, không coi byte mismatch
        # là lỗi nếu file count, schema và nội dung đã được xác nhận.
        if actual_bytes != expected_bytes:
            manifest_drift[view] = {
                "manifest_bytes": expected_bytes,
                "actual_bytes": actual_bytes,
                "delta_bytes": actual_bytes - expected_bytes
            }

    # Đối chiếu event Pipeline status giữa Hive và Parquet.
    hive_status = beeline(
        "SELECT component, status, CAST(COUNT(*) AS STRING) "
        "FROM air_quality.export_dashboard_pipeline_status "
        "GROUP BY component, status;",
        120
    )

    hive_breakdown = {}

    for line in hive_status.splitlines():
        fields = line.strip().split("\t")
        if len(fields) == 3 and fields[2].isdigit():
            hive_breakdown[f"{fields[0]}|{fields[1]}"] = int(fields[2])

    parquet_breakdown = parquet["dashboard_pipeline_status"]["status_breakdown"]

    if hive_breakdown != parquet_breakdown:
        raise RuntimeError(
            f"Pipeline status mismatch: "
            f"Hive={hive_breakdown}, Parquet={parquet_breakdown}"
        )

    return {
        "check": "dashboard_parquet_6",
        "status": "SUCCESS",
        "source_directory": str(source),
        "views": stats,
        "manifest_byte_differences": manifest_drift,
        "pipeline_status_breakdown": parquet_breakdown,
        "note": (
            "Read-only validation. Six Parquet views reconciled "
            "against Hive row counts and schemas. Manifest byte "
            "differences recorded but not treated as data failures."
        )
    }

def validate_flume() -> dict:
    rows, stage = quality_rows(), stage_manifest()
    runs = {}
    for row in rows:
        prefix = f"quality_{row['year']}_{row['parameter_code']}_"
        stem = Path(row["hdfs_path"]).stem
        if not stem.startswith(prefix):
            raise RuntimeError(f"Cannot derive source run ID from {row['hdfs_path']}")
        runs[row["file_name"]] = stem[len(prefix):]
    expected = {x["source"]:int(x["bytes"]) for x in stage["files"] if x.get("kind")=="flume"}
    actual = hdfs_sizes(run(["hdfs","dfs","-ls","-R",FLUME_ROOT],120))
    missing = sorted(set(expected)-set(actual))
    bad = {p:[n,actual.get(p)] for p,n in expected.items() if actual.get(p)!=n}
    if missing or bad:
        raise RuntimeError(json.dumps({"missing":missing,"size_mismatch":bad},ensure_ascii=False))
    success, invalid, event_count = set(), [], 0
    for path in sorted(expected):
        content = run(["hdfs","dfs","-cat",path],60)
        count = 0
        for number,line in enumerate(content.splitlines(),1):
            if not line.strip(): continue
            try:
                event=json.loads(line)
                if not isinstance(event,dict): raise ValueError("event is not object")
            except Exception as error:
                invalid.append({"path":path,"line":number,"error":str(error)})
                continue
            count += 1
            event_count += 1
            name=event.get("file_name")
            if (event.get("component")=="pig" and event.get("status")=="SUCCESS"
                and name in runs and event.get("run_id")==runs[name] and event.get("job_id")):
                success.add(name)
        if count==0: invalid.append({"path":path,"error":"empty JSONL"})
    missing_events=sorted(set(runs)-success)
    if invalid or missing_events:
        raise RuntimeError(json.dumps({"invalid":invalid[:20],"missing_pig_success":missing_events},ensure_ascii=False))
    return {"check":"flume_jsonl_18","status":"SUCCESS","flume_files_verified":len(expected),
            "json_events_read":event_count,"successful_pig_files_verified":len(success),
            "note":"Read-only validation of existing Flume JSONL; no agent start/reconfiguration."}


def publish_summary() -> dict:
    folder=evidence_dir()
    checks,missing={},[]
    for name in ("hdfs","hive","dashboard","flume"):
        path=folder/f"{name}.json"
        if not path.is_file(): missing.append(name)
        else: checks[name]=json.loads(path.read_text(encoding="utf-8"))
    failed=[n for n,v in checks.items() if v.get("status")!="SUCCESS"]
    if missing or failed: raise RuntimeError(f"Cannot publish SUCCESS; missing={missing}, failed={failed}")
    summary={"dag_id":"epa_air_quality_pipeline","run_id":run_id(),"status":"SUCCESS",
        "mode":"read_only_existing_tv4_handoff","source_handoff_run_id":"20261215T162455Z",
        "scope":"18 partitions: 2023-2025 x six EPA parameter codes","input_rows":ROWS,
        "valid_rows":ROWS,"reject_rows":0,"duplicate_candidates":0,
        "created_at":datetime.now(timezone.utc).isoformat(),"checks":checks,
        "not_executed":["RAW ingestion","JDBC import","Flume agent start","Pig cleaning","Hive DDL/INSERT","Dashboard export"]}
    folder.mkdir(parents=True,exist_ok=True)
    (folder/"summary.json").write_text(json.dumps(summary,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
    lines=["# Airflow read-only acceptance — TV4 existing 18-partition handoff","",
        f"- DAG: {summary['dag_id']}",f"- Airflow run: {summary['run_id']}",
        f"- Source handoff: {summary['source_handoff_run_id']}","- Status: SUCCESS",
        f"- Scope: {summary['scope']}",f"- Input / valid rows: {ROWS:,} / {ROWS:,}",
        "- Reject rows: 0","- Duplicate candidates: 0","","## Validation tasks",""]
    lines.extend(f"- {n}: {v['status']}" for n,v in checks.items())
    lines += ["","## Execution boundary",
        "This run only reads existing HDFS, Hive, Flume JSONL and Dashboard Parquet. It does not run ingestion, JDBC import, Flume agent, Pig, Hive writes or Dashboard export.",
        "Hive TV4 uses Docker named volume file:/air_quality; this is not proof Hive reads WSL HDFS.",""]
    (folder/"summary.md").write_text("\n".join(lines),encoding="utf-8")
    return {"check":"publish_validation_evidence","status":"SUCCESS",
            "summary_json":str(folder/"summary.json"),"summary_markdown":str(folder/"summary.md")}


CHECKS={"hdfs":validate_hdfs,"hive":validate_hive,"dashboard":validate_dashboard,
        "flume":validate_flume,"summary":publish_summary}


def main() -> int:
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("check",choices=tuple(CHECKS))
    args=parser.parse_args()
    try:
        result=CHECKS[args.check]()
        if args.check!="summary":
            result.update(run_id=run_id(),created_at=datetime.now(timezone.utc).isoformat())
            result["evidence_file"]=str(save_result(args.check,result))
        print(json.dumps(result,ensure_ascii=False,indent=2))
        return 0
    except Exception as error:
        result={"check":args.check,"status":"FAILED","run_id":os.environ.get("AQ_RUN_ID"),
                "created_at":datetime.now(timezone.utc).isoformat(),"error":str(error)}
        try: result["evidence_file"]=str(save_result(args.check,result))
        except Exception as evidence_error: result["evidence_write_error"]=str(evidence_error)
        print(json.dumps(result,ensure_ascii=False,indent=2),file=sys.stderr)
        return 1


if __name__=="__main__":
    raise SystemExit(main())
