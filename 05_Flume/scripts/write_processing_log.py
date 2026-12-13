#!/usr/bin/env python3
"""Atomically close one genuine pipeline event in a Flume spool directory."""
import argparse
import datetime as dt
import json
import os
import pathlib
import uuid


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--spool", default=os.environ.get("AQ_LOG_SPOOL"))
    p.add_argument("--run-id", default=os.environ.get("AQ_RUN_ID"))
    p.add_argument("--job-id")
    p.add_argument("--file-name", required=True)
    p.add_argument("--component", choices=("ingestion", "validation", "pig", "flume"), required=True)
    p.add_argument("--status", choices=("STARTED", "SUCCESS", "FAILED"), required=True)
    p.add_argument("--input-rows", type=int)
    p.add_argument("--output-rows", type=int)
    p.add_argument("--reject-rows", type=int)
    p.add_argument("--message", required=True)
    args = p.parse_args()
    if not args.spool:
        p.error("--spool or AQ_LOG_SPOOL is required")
    stamp = dt.datetime.now(dt.timezone.utc)
    run_id = args.run_id or stamp.strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
    job_id = args.job_id or run_id + "_" + uuid.uuid4().hex[:8]
    event = {
        "timestamp": stamp.isoformat(), "run_id": run_id, "job_id": job_id,
        "file_name": args.file_name, "component": args.component,
        "status": args.status, "input_rows": args.input_rows,
        "output_rows": args.output_rows, "reject_rows": args.reject_rows,
        "message": args.message,
    }
    spool = pathlib.Path(args.spool)
    spool.mkdir(parents=True, exist_ok=True)
    dest = spool / (job_id + ".json")
    tmp = spool / ("." + job_id + "." + uuid.uuid4().hex + ".tmp")
    try:
        with tmp.open("x", encoding="utf-8", newline="\n") as fh:
            json.dump(event, fh, ensure_ascii=False)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.link(tmp, dest)  # Atomic publication without replacing an existing job ID.
    finally:
        tmp.unlink(missing_ok=True)
    print(dest)


if __name__ == "__main__":
    main()
