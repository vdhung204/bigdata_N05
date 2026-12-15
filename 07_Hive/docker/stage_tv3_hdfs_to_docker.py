#!/usr/bin/env python3
"""Stream the complete TV3 HDFS handoff into the TV4 Docker volume."""
import argparse
import threading
from concurrent.futures import ThreadPoolExecutor
import csv
import hashlib
import io
import json
import re
import subprocess
import sys
import tarfile
import uuid
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

YEARS = range(2020, 2026)
PARAMETERS = ("44201", "42401", "42101", "42602", "88101", "81102")
CURATED = "/air_quality/curated/measurements"
QUALITY = "/air_quality/output/pig/quality_summary"
FLUME = "/air_quality/logs/flume"
REJECT = "/air_quality/reject/hourly"
QUALITY_COLUMNS = (
    "file_name", "year", "parameter_code", "input_rows", "valid_rows",
    "reject_rows", "duplicate_candidates", "missing_by_column", "qualifier_counts",
)

# Populated from recursive HDFS listings, which already include file byte sizes.
HDFS_SIZE_CACHE = {}


def run(args, check=True, **kwargs):
    p = subprocess.run(args, text=True, capture_output=True, **kwargs)
    if check and p.returncode:
        raise RuntimeError(
            "Command failed: " + " ".join(args) + "\n" + p.stderr.strip()
        )
    return p


def find_hdfs(root, kind, required=True):
    """List HDFS entries recursively and classify them from ls permissions.

    Hadoop dfs -find does not support POSIX -type predicates.
    dfs -ls -R emits a permission column: directories start with 'd';
    regular files start with '-'.
    """
    if kind not in ("d", "f"):
        raise ValueError("kind must be d or f")
    p = run(["hdfs", "dfs", "-ls", "-R", root], check=False)
    if p.returncode:
        message = p.stderr.strip()
        if not required and (
            "No such file or directory" in message
            or "File does not exist" in message
            or "Path not found" in message
        ):
            return []
        raise RuntimeError("Cannot read HDFS path " + root + ": " + message)

    matches = []
    for line in p.stdout.splitlines():
        fields = line.split(maxsplit=7)
        if len(fields) < 8:
            continue
        permission = fields[0]
        path = fields[7]
        if permission.startswith("d"):
            entry_kind = "d"
        elif permission.startswith("-"):
            entry_kind = "f"
        else:
            continue
        if entry_kind == "f":
            try:
                HDFS_SIZE_CACHE[path] = int(fields[4])
            except (ValueError, IndexError):
                raise RuntimeError("Cannot parse HDFS file size from listing: " + line)
        if entry_kind == kind:
            matches.append(path)
    return sorted(matches)


def size_hdfs(path):
    # dfs -ls -R already returned the byte size. Avoid one new JVM startup
    # (hdfs dfs -stat) for every part file in the 38-GB curated dataset.
    if path in HDFS_SIZE_CACHE:
        return HDFS_SIZE_CACHE[path]
    return int(run(["hdfs", "dfs", "-stat", "%b", path]).stdout.strip())


def read_hdfs(path):
    p = subprocess.run(
        ["hdfs", "dfs", "-cat", path],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    if p.returncode:
        raise RuntimeError("Cannot read " + path + ": " + p.stderr.decode(errors="replace"))
    return p.stdout


def partition_key(path):
    m = re.search(r"/year=(\d{4})/parameter_code=(\d+)(?:/|$)", path)
    return (int(m.group(1)), m.group(2)) if m else None


def validate_quality(paths):
    expected = {(y, p) for y in YEARS for p in PARAMETERS}
    found = {}
    names = set()
    totals = [0, 0, 0]
    rows_out = []
    if len(paths) != 36:
        raise RuntimeError("Expected 36 quality CSV files; found " + str(len(paths)))
    for path in paths:
        reader = csv.DictReader(io.StringIO(read_hdfs(path).decode("utf-8-sig")))
        if tuple(reader.fieldnames or ()) != QUALITY_COLUMNS:
            raise RuntimeError("Unexpected quality CSV schema: " + path)
        rows = list(reader)
        if len(rows) != 1:
            raise RuntimeError("Expected exactly one summary row: " + path)
        row = rows[0]
        key = (int(row["year"]), row["parameter_code"].strip())
        if key not in expected or key in found:
            raise RuntimeError("Unexpected or duplicate quality partition: " + str(key))
        name = row["file_name"].strip()
        if not name or name in names:
            raise RuntimeError("Missing or duplicate quality file_name: " + path)
        names.add(name)
        vals = [int(row[k]) for k in ("input_rows", "valid_rows", "reject_rows")]
        if vals[0] <= 0 or vals[0] != vals[1] + vals[2]:
            raise RuntimeError("Invalid input/valid/reject reconciliation: " + path)
        duplicate = int(row["duplicate_candidates"])
        found[key] = row
        for i, value in enumerate(vals):
            totals[i] += value
        rows_out.append({
            "file_name": name, "year": key[0], "parameter_code": key[1],
            "input_rows": vals[0], "valid_rows": vals[1], "reject_rows": vals[2],
            "duplicate_candidates": duplicate, "hdfs_path": path,
        })
    if set(found) != expected:
        raise RuntimeError("Quality scope missing partitions: " + str(sorted(expected - set(found))))
    return rows_out, totals


class HashReader:
    def __init__(self, stream):
        self.stream = stream
        self.hash = hashlib.sha256()
        self.count = 0

    def read(self, n=-1):
        b = self.stream.read(n)
        self.hash.update(b)
        self.count += len(b)
        return b


def docker_exec(cid, args, input_bytes=None):
    command = ["docker", "exec"]
    if input_bytes is not None:
        command.append("-i")
    command += [cid] + args
    p = subprocess.run(command, input=input_bytes, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if p.returncode:
        raise RuntimeError(
            "Docker command failed: " + " ".join(args) + "\n" +
            p.stderr.decode(errors="replace")
        )
    return p.stdout.decode(errors="replace")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--container", required=True)
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--evidence-root", default="10_Evidence/TV4")
    args = ap.parse_args()

    run_id = args.run_id or (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
    )
    stage_name = ".tv3_full_stage_" + run_id
    stage = "/air_quality/" + stage_name
    evidence = Path(args.evidence_root) / ("tv3_full_stage_" + run_id)
    evidence.mkdir(parents=True, exist_ok=True)

    print("TV3_HDFS_TO_DOCKER_START", flush=True)
    print("RUN_ID=" + run_id)
    fs = run(["hdfs", "getconf", "-confKey", "fs.defaultFS"], check=False)
    fs_default = fs.stdout.strip() if fs.returncode == 0 else "unknown"
    print("TV3_FS_DEFAULT=" + fs_default)

    expected = {(y, p) for y in YEARS for p in PARAMETERS}
    partition_dirs = find_hdfs(CURATED, "d")
    actual = {k for p in partition_dirs if (k := partition_key(p)) is not None}
    if actual != expected:
        raise RuntimeError(
            "Curated partitions are not 36/36. Missing=" +
            str(sorted(expected - actual)) + "; extra=" + str(sorted(actual - expected))
        )

    curated_files = [
        p for p in find_hdfs(CURATED, "f")
        if PurePosixPath(p).name.startswith("part-") and partition_key(p) in expected
    ]
    per_partition = {}
    for p in curated_files:
        k = partition_key(p)
        per_partition[k] = per_partition.get(k, 0) + 1
    if set(per_partition) != expected:
        raise RuntimeError("One or more curated partitions contain no part files")

    quality_files = [
        p for p in find_hdfs(QUALITY, "f")
        if PurePosixPath(p).parent.as_posix() == QUALITY
        and PurePosixPath(p).name.startswith("quality_")
        and PurePosixPath(p).suffix.lower() == ".csv"
    ]
    quality_rows, totals = validate_quality(quality_files)

    flume_files = [
        p for p in find_hdfs(FLUME, "f")
        if PurePosixPath(p).parent.as_posix() == FLUME
        and not PurePosixPath(p).name.startswith((".", "_"))
    ]
    if len(flume_files) != 36:
        raise RuntimeError("Expected 36 top-level Flume logs; found " + str(len(flume_files)))

    reject_candidates = [
        p for p in find_hdfs(REJECT, "f", required=False)
        if PurePosixPath(p).name.startswith("part-")
    ]
    reject_count = run(["hdfs", "dfs", "-count", REJECT], check=False)
    reject_total_bytes = None
    if reject_count.returncode == 0:
        count_fields = reject_count.stdout.strip().split()
        if len(count_fields) >= 4:
            reject_total_bytes = int(count_fields[-2])
    reject_zero_byte_files_skipped = 0
    if reject_total_bytes == 0:
        # The HDFS reject tree is empty (0 total bytes); preserve the directory
        # but do not spend hundreds of HDFS process launches transferring empty files.
        reject_files = []
        reject_zero_byte_files_skipped = len(reject_candidates)
    else:
        reject_files = reject_candidates

    specs = []
    for src in curated_files:
        rel = src[len(CURATED):].lstrip("/")
        specs.append((src, "air_quality/" + stage_name + "/curated/measurements/" + rel, size_hdfs(src), "curated"))
    for src in quality_files:
        specs.append((src, "air_quality/" + stage_name + "/output/pig/quality_summary/" + PurePosixPath(src).name, size_hdfs(src), "quality"))
    for src in flume_files:
        specs.append((src, "air_quality/" + stage_name + "/logs/flume/" + PurePosixPath(src).name, size_hdfs(src), "flume"))
    for src in reject_files:
        rel = src[len(REJECT):].lstrip("/")
        specs.append((src, "air_quality/" + stage_name + "/reject/hourly/" + rel, size_hdfs(src), "reject"))

    total_bytes = sum(x[2] for x in specs)
    print("CURATED_PARTITIONS=36")
    print("CURATED_PART_FILES=" + str(len(curated_files)))
    print("QUALITY_FILES=" + str(len(quality_files)))
    print("FLUME_FILES=" + str(len(flume_files)))
    print("REJECT_PART_FILES=" + str(len(reject_files)))
    print("REJECT_ZERO_BYTE_FILES_SKIPPED=" + str(reject_zero_byte_files_skipped))
    print("QUALITY_INPUT_ROWS=" + str(totals[0]))
    print("QUALITY_VALID_ROWS=" + str(totals[1]))
    print("QUALITY_REJECT_ROWS=" + str(totals[2]))
    print("TRANSFER_BYTES=" + str(total_bytes))

    docker_exec(args.container, ["tar", "--version"])
    df = docker_exec(args.container, ["df", "-Pk", "/air_quality"])
    fields = df.strip().splitlines()[-1].split()
    available = int(fields[3]) * 1024
    required = total_bytes + max(1024**3, int(total_bytes * 0.05))
    print("DOCKER_VOLUME_AVAILABLE_BYTES=" + str(available))
    print("DOCKER_VOLUME_REQUIRED_BYTES=" + str(required))
    if available < required:
        raise RuntimeError("Insufficient Docker volume space; no live input was changed")

    docker_exec(args.container, [
        "mkdir", "-p",
        stage + "/curated/measurements",
        stage + "/output/pig/quality_summary",
        stage + "/logs/flume",
        stage + "/reject/hourly",
    ])

    # Inventory the existing partial stage once. Files are reusable only when
    # their byte length exactly matches the HDFS source; their SHA-256 is then
    # recorded and checked again during the final Docker-stage verification.
    inventory_code = r'''
import hashlib, json, os, sys
items = json.load(sys.stdin)
out = {}
for item in items:
    path = "/" + item["target"]
    try:
        if not os.path.isfile(path) or os.path.getsize(path) != item["bytes"]:
            continue
        digest = hashlib.sha256()
        with open(path, "rb") as stream:
            for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
                digest.update(block)
        out[item["target"]] = {"bytes": item["bytes"], "sha256": digest.hexdigest()}
    except OSError:
        continue
print(json.dumps(out))
'''
    inventory_payload = [
        {"target": target, "bytes": size}
        for _, target, size, _ in specs
    ]
    existing_inventory = json.loads(docker_exec(
        args.container, ["python3", "-c", inventory_code],
        input_bytes=json.dumps(inventory_payload).encode("utf-8")
    ))
    print("REUSABLE_EXISTING_FILES=" + str(len(existing_inventory)), flush=True)

    manifest_files = []
    progress = {"done": 0}
    progress_lock = threading.Lock()

    def transfer_batch(batch):
        local_manifest = []
        tar_process = subprocess.Popen(
            ["docker", "exec", "-i", args.container, "tar", "-xpf", "-", "-C", "/"],
            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
        )
        try:
            with tarfile.open(fileobj=tar_process.stdin, mode="w|") as archive:
                for src, target, size, kind in batch:
                    existing = existing_inventory.get(target)
                    if existing is not None and existing["bytes"] == size:
                        digest = existing["sha256"]
                    else:
                        cat = subprocess.Popen(
                            ["hdfs", "dfs", "-cat", src],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL
                        )
                        reader = HashReader(cat.stdout)
                        info = tarfile.TarInfo(target)
                        info.size = size
                        info.mode = 0o644
                        info.mtime = 0
                        archive.addfile(info, reader)
                        cat.stdout.close()
                        rc = cat.wait()
                        if rc or reader.count != size:
                            raise RuntimeError(
                                "HDFS stream mismatch for " + src +
                                ": expected=" + str(size) + ", read=" + str(reader.count)
                            )
                        digest = reader.hash.hexdigest()

                    local_manifest.append({
                        "source": src, "target": target, "bytes": size,
                        "kind": kind, "sha256": digest,
                    })
                    with progress_lock:
                        progress["done"] += 1
                        done = progress["done"]
                    if done % 25 == 0 or done == len(specs):
                        print(
                            "STREAMED_FILES=" + str(done) + "/" + str(len(specs)),
                            flush=True
                        )

            if tar_process.stdin:
                tar_process.stdin.close()
            rc = tar_process.wait()
            err = tar_process.stderr.read().decode(errors="replace") if tar_process.stderr else ""
            if rc:
                raise RuntimeError("Docker tar extraction failed: " + err)
            return local_manifest
        except Exception:
            if tar_process.poll() is None:
                try:
                    tar_process.terminate()
                    tar_process.wait()
                except Exception:
                    pass
            raise

    # Two independent streams reduce per-file startup overhead without
    # overloading the 16-GB workstation.
    worker_count = 2
    batches = [specs[i::worker_count] for i in range(worker_count)]
    with ThreadPoolExecutor(max_workers=worker_count) as pool:
        futures = [pool.submit(transfer_batch, batch) for batch in batches if batch]
        for future in futures:
            manifest_files.extend(future.result())

    manifest = {
        "run_id": run_id, "created_utc": datetime.now(timezone.utc).isoformat(),
        "source_fs_default": fs_default,
        "years": list(YEARS), "parameter_codes": list(PARAMETERS),
        "curated_partitions": 36, "curated_part_files": len(curated_files),
        "quality_files": len(quality_files), "flume_files": len(flume_files),
        "reject_part_files": len(reject_files),
        "reject_zero_byte_files_skipped": reject_zero_byte_files_skipped,
        "quality_input_rows": totals[0], "quality_valid_rows": totals[1],
        "quality_reject_rows": totals[2], "total_bytes": total_bytes,
        "files": manifest_files, "staging_root": stage,
    }
    manifest_path = evidence / "stage_manifest.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    with (evidence / "quality_summary.tsv").open("w", encoding="utf-8", newline="") as f:
        f.write("year\tparameter_code\tfile_name\tinput_rows\tvalid_rows\treject_rows\tduplicate_candidates\thdfs_path\n")
        for row in sorted(quality_rows, key=lambda x: (x["year"], x["parameter_code"])):
            f.write(
                f"{row['year']}\t{row['parameter_code']}\t{row['file_name']}\t"
                f"{row['input_rows']}\t{row['valid_rows']}\t{row['reject_rows']}\t"
                f"{row['duplicate_candidates']}\t{row['hdfs_path']}\n"
            )

    verify_code = r'''
import glob, hashlib, json, os, re, sys
m = json.load(sys.stdin)
for item in m["files"]:
    p = "/" + item["target"]
    if not os.path.isfile(p) or os.path.getsize(p) != item["bytes"]:
        raise SystemExit("MISSING_OR_SIZE_MISMATCH: " + p)
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for block in iter(lambda: f.read(8 * 1024 * 1024), b""):
            h.update(block)
    if h.hexdigest() != item["sha256"]:
        raise SystemExit("SHA256_MISMATCH: " + p)
root = m["staging_root"]
parts = set()
for p in glob.glob(root + "/curated/measurements/year=*/parameter_code=*"):
    x = re.search(r"/year=(\d{4})/parameter_code=(\d+)$", p)
    if x:
        parts.add((int(x.group(1)), x.group(2)))
expected = {(y, c) for y in m["years"] for c in m["parameter_codes"]}
quality = glob.glob(root + "/output/pig/quality_summary/quality_*.csv")
flume = [p for p in glob.glob(root + "/logs/flume/*") if os.path.isfile(p)]
if parts != expected or len(quality) != 36 or len(flume) != 36:
    raise SystemExit("STAGED_SCOPE_MISMATCH")
print("DOCKER_STAGE_SHA256_PASS files=" + str(len(m["files"])))
print("DOCKER_STAGE_PARTITIONS_PASS count=" + str(len(parts)))
print("DOCKER_STAGE_QUALITY_PASS count=" + str(len(quality)))
print("DOCKER_STAGE_FLUME_PASS count=" + str(len(flume)))
'''
    result = docker_exec(
        args.container, ["python3", "-c", verify_code],
        input_bytes=json.dumps(manifest).encode("utf-8")
    )
    print(result.strip())

    run(["docker", "cp", str(manifest_path), args.container + ":" + stage + "/stage_manifest.json"])
    swap_script = r'''
set -Eeuo pipefail
STAGE="$1"
RUN="$2"
BACKUP="/air_quality/_handoff_backups/$RUN"
mkdir -p "$BACKUP"
MOVED=""
rollback() {
  rc=$?
  trap - ERR
  for rel in $MOVED; do
    target="/air_quality/$rel"
    saved="$BACKUP/$rel"
    rm -rf "$target"
    if [[ -e "$saved" ]]; then
      mkdir -p "$(dirname "$target")"
      mv "$saved" "$target"
    fi
  done
  exit "$rc"
}
trap rollback ERR
for rel in curated/measurements output/pig/quality_summary logs/flume reject/hourly; do
  target="/air_quality/$rel"
  saved="$BACKUP/$rel"
  source="$STAGE/$rel"
  mkdir -p "$(dirname "$saved")" "$(dirname "$target")"
  if [[ -e "$target" ]]; then mv "$target" "$saved"; fi
  MOVED="$MOVED $rel"
  mv "$source" "$target"
done
trap - ERR
mv "$STAGE/stage_manifest.json" "/air_quality/tv3_full_handoff_manifest_$RUN.json"
rm -rf "$STAGE"
echo "PRESERVED_PREVIOUS_INPUTS=$BACKUP"
'''
    docker_exec(args.container, ["bash", "-lc", swap_script, "stage", stage, run_id])
    print("EVIDENCE_DIR=" + str(evidence))
    print("MANIFEST=" + str(manifest_path))
    print("TV3_TO_DOCKER_STAGE_COMPLETED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print("TV3_TO_DOCKER_STAGE_FAILED: " + str(exc), file=sys.stderr)
        sys.exit(1)
