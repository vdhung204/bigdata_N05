#!/usr/bin/env python3
"""Validate and hand off the retained TV3 three-year scope to the TV4 Docker volume.

The 2023-2025 curated files already present in the live Docker volume are reused
only when every file matches the SHA-256 recorded by the previous full handoff
manifest. Quality and Flume inputs are filtered to the same 18 year/code pairs
and staged separately before an atomic directory swap.
"""
import argparse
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

YEARS = (2023, 2024, 2025)
PARAMETERS = ("44201", "42401", "42101", "42602", "88101", "81102")
EXPECTED = {(year, code) for year in YEARS for code in PARAMETERS}
CURATED = "/air_quality/curated/measurements"
QUALITY = "/air_quality/output/pig/quality_summary"
FLUME = "/air_quality/logs/flume"
REJECT = "/air_quality/reject/hourly"
QUALITY_COLUMNS = (
    "file_name", "year", "parameter_code", "input_rows", "valid_rows",
    "reject_rows", "duplicate_candidates", "missing_by_column", "qualifier_counts",
)
HDFS_SIZE_CACHE = {}


def run(command, check=True, **kwargs):
    proc = subprocess.run(command, text=True, capture_output=True, **kwargs)
    if check and proc.returncode:
        raise RuntimeError(
            "Command failed: " + " ".join(command) + "\n" + proc.stderr.strip()
        )
    return proc


def docker_exec(container, command, input_bytes=None):
    args = ["docker", "exec"]
    if input_bytes is not None:
        args.append("-i")
    args += [container] + command
    proc = subprocess.run(
        args, input=input_bytes, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    if proc.returncode:
        raise RuntimeError(
            "Docker command failed: " + " ".join(command) + "\n" +
            proc.stderr.decode(errors="replace")
        )
    return proc.stdout.decode(errors="replace")


def find_hdfs(root, kind, required=True):
    if kind not in ("d", "f"):
        raise ValueError("kind must be d or f")
    proc = run(["hdfs", "dfs", "-ls", "-R", root], check=False)
    if proc.returncode:
        message = proc.stderr.strip()
        if not required and (
            "No such file or directory" in message
            or "File does not exist" in message
            or "Path not found" in message
        ):
            return []
        raise RuntimeError("Cannot read HDFS path " + root + ": " + message)

    found = []
    for line in proc.stdout.splitlines():
        fields = line.split(maxsplit=7)
        if len(fields) < 8:
            continue
        permission, path = fields[0], fields[7]
        entry_kind = "d" if permission.startswith("d") else (
            "f" if permission.startswith("-") else None
        )
        if entry_kind == "f":
            try:
                HDFS_SIZE_CACHE[path] = int(fields[4])
            except (ValueError, IndexError):
                raise RuntimeError("Cannot parse HDFS size: " + line)
        if entry_kind == kind:
            found.append(path)
    return sorted(found)


def size_hdfs(path):
    if path not in HDFS_SIZE_CACHE:
        HDFS_SIZE_CACHE[path] = int(
            run(["hdfs", "dfs", "-stat", "%b", path]).stdout.strip()
        )
    return HDFS_SIZE_CACHE[path]


def read_hdfs(path):
    proc = subprocess.run(
        ["hdfs", "dfs", "-cat", path],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    if proc.returncode:
        raise RuntimeError(
            "Cannot read " + path + ": " +
            proc.stderr.decode(errors="replace")
        )
    return proc.stdout


def partition_key(path):
    match = re.search(
        r"/year=(\d{4})/parameter_code=(\d+)(?:/|$)", path
    )
    return (int(match.group(1)), match.group(2)) if match else None


def validate_quality(paths):
    found = {}
    selected_paths = []
    names = set()
    totals = [0, 0, 0]
    rows_out = []

    for path in paths:
        reader = csv.DictReader(
            io.StringIO(read_hdfs(path).decode("utf-8-sig"))
        )
        if tuple(reader.fieldnames or ()) != QUALITY_COLUMNS:
            raise RuntimeError("Unexpected quality CSV schema: " + path)
        rows = list(reader)
        if len(rows) != 1:
            raise RuntimeError("Expected exactly one summary row: " + path)

        row = rows[0]
        key = (int(row["year"]), row["parameter_code"].strip())
        if key not in EXPECTED:
            continue
        if key in found:
            raise RuntimeError("Duplicate quality partition: " + str(key))

        name = row["file_name"].strip()
        if not name or name in names:
            raise RuntimeError("Missing or duplicate quality file_name: " + path)
        names.add(name)
        values = [
            int(row[column])
            for column in ("input_rows", "valid_rows", "reject_rows")
        ]
        if values[0] <= 0 or values[0] != values[1] + values[2]:
            raise RuntimeError(
                "Invalid input/valid/reject reconciliation: " + path
            )

        found[key] = row
        selected_paths.append(path)
        for index, value in enumerate(values):
            totals[index] += value
        rows_out.append({
            "file_name": name,
            "year": key[0],
            "parameter_code": key[1],
            "input_rows": values[0],
            "valid_rows": values[1],
            "reject_rows": values[2],
            "duplicate_candidates": int(row["duplicate_candidates"]),
            "hdfs_path": path,
        })

    if set(found) != EXPECTED:
        raise RuntimeError(
            "Quality scope is not 18/18. Missing=" +
            str(sorted(EXPECTED - set(found))) +
            "; extra=" + str(sorted(set(found) - EXPECTED))
        )
    return selected_paths, rows_out, totals


def flume_key(payload):
    keys = set()
    for line in payload.decode("utf-8-sig", errors="replace").splitlines():
        try:
            event = json.loads(line)
        except (json.JSONDecodeError, TypeError):
            continue
        run_id = str(event.get("run_id") or "")
        file_name = str(event.get("file_name") or "")
        match = re.search(r"(?:^|_)(20\d{2})_(\d{5})(?:_|$)", run_id)
        if match:
            keys.add((int(match.group(1)), match.group(2)))
            continue
        match = re.search(r"hourly_(\d{5})_(20\d{2})\.csv", file_name)
        if match:
            keys.add((int(match.group(2)), match.group(1)))
    return keys


def select_flume(paths):
    by_key = {}
    for path in paths:
        if PurePosixPath(path).parent.as_posix() != FLUME:
            continue
        name = PurePosixPath(path).name
        if name.startswith((".", "_")):
            continue
        keys = flume_key(read_hdfs(path)) & EXPECTED
        if not keys:
            continue
        if len(keys) != 1:
            raise RuntimeError(
                "Flume file maps to multiple target partitions: " + path +
                " -> " + str(sorted(keys))
            )
        key = next(iter(keys))
        if key in by_key:
            raise RuntimeError(
                "Multiple Flume logs for " + str(key) + ": " +
                by_key[key] + " and " + path
            )
        by_key[key] = path

    if set(by_key) != EXPECTED:
        raise RuntimeError(
            "Flume scope is not 18/18. Missing=" +
            str(sorted(EXPECTED - set(by_key))) +
            "; extra=" + str(sorted(set(by_key) - EXPECTED))
        )
    return [by_key[key] for key in sorted(by_key)]


def load_previous_manifest(container, evidence_root):
    # Prefer a manifest already persisted in the Docker volume. The original
    # 36-partition TV4 stage script, however, kept its manifest only in the
    # host evidence directory and then removed the temporary Docker stage.
    # Support that existing, valid handoff without retransferring CURATED.
    docker_path = docker_exec(
        container,
        ["bash", "-lc",
         "ls -1t /air_quality/tv3_full_handoff_manifest_*.json 2>/dev/null | head -1"],
    ).strip()
    if docker_path:
        manifest = json.loads(docker_exec(container, ["cat", docker_path]))
        manifest_source = docker_path
    else:
        evidence = Path(evidence_root)
        candidates = []
        for pattern in (
            "tv3_full_stage_*/stage_manifest.json",
            "tv3_three_year_stage_*/stage_manifest.json",
        ):
            candidates.extend(evidence.glob(pattern))
        candidates = sorted(
            set(candidates), key=lambda item: item.stat().st_mtime, reverse=True
        )
        manifest = None
        manifest_source = ""
        for candidate in candidates:
            try:
                candidate_manifest = json.loads(
                    candidate.read_text(encoding="utf-8")
                )
            except (OSError, json.JSONDecodeError):
                continue
            candidate_curated = [
                item for item in candidate_manifest.get("files", [])
                if item.get("kind") == "curated"
            ]
            if candidate_curated:
                manifest = candidate_manifest
                manifest_source = str(candidate)
                break
        if manifest is None:
            raise RuntimeError(
                "No previous TV3 manifest with CURATED SHA-256 checksums was "
                "found in Docker or " + str(evidence_root) +
                ". Refusing to overwrite or re-transfer curated data."
            )

    curated = {
        item["source"]: item
        for item in manifest.get("files", [])
        if item.get("kind") == "curated"
    }
    if not curated:
        raise RuntimeError("Previous handoff manifest has no curated checksums")
    return manifest_source, manifest, curated


def verify_live_curated(container, curated_files, previous_curated):
    items = []
    for source in curated_files:
        old = previous_curated.get(source)
        if not old:
            raise RuntimeError(
                "Curated file absent from previous SHA-256 manifest: " + source
            )
        source_bytes = size_hdfs(source)
        if int(old.get("bytes", -1)) != source_bytes:
            raise RuntimeError(
                "HDFS size differs from previous manifest: " + source
            )
        rel = source[len(CURATED):].lstrip("/")
        target = "air_quality/curated/measurements/" + rel
        digest = old.get("sha256", "")
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise RuntimeError("Invalid previous SHA-256 for " + source)
        items.append({
            "source": source,
            "target": target,
            "bytes": source_bytes,
            "kind": "curated",
            "sha256": digest,
            "staged_target": None,
        })

    if len(items) != len(curated_files):
        raise RuntimeError("Curated manifest item count mismatch")

    verify_code = r'''
import glob, hashlib, json, os, sys
items = json.load(sys.stdin)
expected_files = {"/" + item["target"]: item for item in items}
actual_files = set(glob.glob(
    "/air_quality/curated/measurements/year=*/parameter_code=*/part-*"
))
if actual_files != set(expected_files):
    missing = sorted(set(expected_files) - actual_files)
    extra = sorted(actual_files - set(expected_files))
    raise SystemExit("LIVE_CURATED_FILE_SET_MISMATCH missing=%r extra=%r" % (missing[:5], extra[:5]))
parts = set()
for path in glob.glob("/air_quality/curated/measurements/year=*/parameter_code=*"):
    if os.path.isdir(path):
        parts.add(path)
expected_parts = {
    "/air_quality/curated/measurements/year=%s/parameter_code=%s" % (y, c)
    for y in (2023, 2024, 2025)
    for c in ("44201", "42401", "42101", "42602", "88101", "81102")
}
if parts != expected_parts:
    raise SystemExit("LIVE_CURATED_PARTITIONS_MISMATCH")
for path, item in expected_files.items():
    if not os.path.isfile(path) or os.path.getsize(path) != item["bytes"]:
        raise SystemExit("LIVE_CURATED_SIZE_MISMATCH: " + path)
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != item["sha256"]:
        raise SystemExit("LIVE_CURATED_SHA256_MISMATCH: " + path)
print("LIVE_CURATED_REUSE_SHA256_PASS files=%d partitions=%d" %
      (len(expected_files), len(parts)))
'''
    result = docker_exec(
        container, ["python3", "-c", verify_code],
        input_bytes=json.dumps(items).encode("utf-8"),
    )
    print(result.strip(), flush=True)
    return items


class HashReader:
    def __init__(self, stream):
        self.stream = stream
        self.digest = hashlib.sha256()
        self.count = 0

    def read(self, size=-1):
        block = self.stream.read(size)
        self.digest.update(block)
        self.count += len(block)
        return block


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--container", required=True)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--evidence-root", default="10_Evidence/TV4")
    args = parser.parse_args()

    run_id = args.run_id or (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") +
        "_" + uuid.uuid4().hex[:8]
    )
    stage_name = ".tv3_three_year_stage_" + run_id
    stage = "/air_quality/" + stage_name
    evidence = Path(args.evidence_root) / ("tv3_three_year_stage_" + run_id)
    evidence.mkdir(parents=True, exist_ok=True)

    print("TV3_THREE_YEAR_STAGE_START", flush=True)
    print("RUN_ID=" + run_id)
    print("YEARS=" + ",".join(map(str, YEARS)))
    print("PARAMETERS=" + ",".join(PARAMETERS))

    fs = run(["hdfs", "getconf", "-confKey", "fs.defaultFS"], check=False)
    fs_default = fs.stdout.strip() if fs.returncode == 0 else "unknown"
    print("TV3_FS_DEFAULT=" + fs_default)

    partition_dirs = find_hdfs(CURATED, "d")
    actual_partitions = {
        key for path in partition_dirs
        if (key := partition_key(path)) is not None
    }
    if actual_partitions != EXPECTED:
        raise RuntimeError(
            "HDFS curated scope is not 18/18. Missing=" +
            str(sorted(EXPECTED - actual_partitions)) +
            "; extra=" + str(sorted(actual_partitions - EXPECTED))
        )

    curated_files = [
        path for path in find_hdfs(CURATED, "f")
        if PurePosixPath(path).name.startswith("part-")
        and partition_key(path) in EXPECTED
    ]
    per_partition = {}
    for path in curated_files:
        key = partition_key(path)
        per_partition[key] = per_partition.get(key, 0) + 1
    if set(per_partition) != EXPECTED:
        raise RuntimeError("One or more HDFS curated partitions have no part files")

    previous_path, previous_manifest, previous_curated = load_previous_manifest(
        args.container, args.evidence_root
    )
    curated_manifest = verify_live_curated(
        args.container, curated_files, previous_curated
    )

    quality_all = [
        path for path in find_hdfs(QUALITY, "f")
        if PurePosixPath(path).parent.as_posix() == QUALITY
        and PurePosixPath(path).name.startswith("quality_")
        and PurePosixPath(path).suffix.lower() == ".csv"
    ]
    quality_files, quality_rows, totals = validate_quality(quality_all)

    flume_all = find_hdfs(FLUME, "f")
    flume_files = select_flume(flume_all)

    reject_candidates = [
        path for path in find_hdfs(REJECT, "f", required=False)
        if PurePosixPath(path).name.startswith("part-")
        and partition_key(path) in EXPECTED
    ]
    reject_count = run(["hdfs", "dfs", "-count", REJECT], check=False)
    reject_total_bytes = None
    if reject_count.returncode == 0:
        fields = reject_count.stdout.strip().split()
        if len(fields) >= 4:
            reject_total_bytes = int(fields[-2])
    if reject_total_bytes == 0:
        reject_files = []
        reject_zero_byte_files_skipped = len(reject_candidates)
    else:
        reject_files = reject_candidates
        reject_zero_byte_files_skipped = 0

    specs = []
    for source in quality_files:
        name = PurePosixPath(source).name
        specs.append((
            source,
            "air_quality/" + stage_name + "/output/pig/quality_summary/" + name,
            "air_quality/output/pig/quality_summary/" + name,
            size_hdfs(source),
            "quality",
        ))
    for source in flume_files:
        name = PurePosixPath(source).name
        specs.append((
            source,
            "air_quality/" + stage_name + "/logs/flume/" + name,
            "air_quality/logs/flume/" + name,
            size_hdfs(source),
            "flume",
        ))
    for source in reject_files:
        rel = source[len(REJECT):].lstrip("/")
        specs.append((
            source,
            "air_quality/" + stage_name + "/reject/hourly/" + rel,
            "air_quality/reject/hourly/" + rel,
            size_hdfs(source),
            "reject",
        ))

    transfer_bytes = sum(spec[3] for spec in specs)
    print("CURATED_PARTITIONS=18")
    print("CURATED_PART_FILES=" + str(len(curated_files)))
    print("CURATED_REUSED_FILES=" + str(len(curated_manifest)))
    print("QUALITY_FILES=" + str(len(quality_files)))
    print("FLUME_FILES=" + str(len(flume_files)))
    print("REJECT_PART_FILES=" + str(len(reject_files)))
    print("REJECT_ZERO_BYTE_FILES_SKIPPED=" + str(reject_zero_byte_files_skipped))
    print("QUALITY_INPUT_ROWS=" + str(totals[0]))
    print("QUALITY_VALID_ROWS=" + str(totals[1]))
    print("QUALITY_REJECT_ROWS=" + str(totals[2]))
    print("TRANSFER_BYTES_QUALITY_FLUME_REJECT=" + str(transfer_bytes))
    print("PREVIOUS_MANIFEST=" + previous_path)

    docker_exec(args.container, ["tar", "--version"])
    df = docker_exec(args.container, ["df", "-Pk", "/air_quality"])
    fields = df.strip().splitlines()[-1].split()
    available = int(fields[3]) * 1024
    required = transfer_bytes + max(256 * 1024**2, int(transfer_bytes * 0.10))
    print("DOCKER_VOLUME_AVAILABLE_BYTES=" + str(available))
    print("DOCKER_VOLUME_REQUIRED_BYTES=" + str(required))
    if available < required:
        raise RuntimeError("Insufficient Docker volume space; live inputs were not changed")

    docker_exec(args.container, [
        "mkdir", "-p",
        stage + "/output/pig/quality_summary",
        stage + "/logs/flume",
        stage + "/reject/hourly",
    ])

    staged_manifest_files = []
    tar_process = subprocess.Popen(
        ["docker", "exec", "-i", args.container, "tar", "-xpf", "-", "-C", "/"],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    try:
        with tarfile.open(fileobj=tar_process.stdin, mode="w|") as archive:
            for source, staged_target, final_target, size, kind in specs:
                cat = subprocess.Popen(
                    ["hdfs", "dfs", "-cat", source],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
                reader = HashReader(cat.stdout)
                info = tarfile.TarInfo(staged_target)
                info.size = size
                info.mode = 0o644
                info.mtime = 0
                archive.addfile(info, reader)
                cat.stdout.close()
                rc = cat.wait()
                stderr = cat.stderr.read().decode(errors="replace") if cat.stderr else ""
                if rc or reader.count != size:
                    raise RuntimeError(
                        "HDFS stream mismatch for " + source +
                        ": expected=" + str(size) +
                        ", read=" + str(reader.count) + "; " + stderr
                    )
                staged_manifest_files.append({
                    "source": source,
                    "target": final_target,
                    "staged_target": staged_target,
                    "bytes": size,
                    "kind": kind,
                    "sha256": reader.digest.hexdigest(),
                })
                print(
                    "STAGED_FILE=" + str(len(staged_manifest_files)) +
                    "/" + str(len(specs)) + " kind=" + kind,
                    flush=True,
                )
        if tar_process.stdin:
            tar_process.stdin.close()
        rc = tar_process.wait()
        tar_error = (
            tar_process.stderr.read().decode(errors="replace")
            if tar_process.stderr else ""
        )
        if rc:
            raise RuntimeError("Docker tar extraction failed: " + tar_error)
    except Exception:
        if tar_process.poll() is None:
            tar_process.terminate()
            tar_process.wait()
        raise

    manifest_files = curated_manifest + staged_manifest_files
    manifest = {
        "run_id": run_id,
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "source_fs_default": fs_default,
        "years": list(YEARS),
        "parameter_codes": list(PARAMETERS),
        "curated_partitions": len(EXPECTED),
        "curated_part_files": len(curated_files),
        "curated_reused_from_manifest": previous_path,
        "quality_files": len(quality_files),
        "flume_files": len(flume_files),
        "reject_part_files": len(reject_files),
        "reject_zero_byte_files_skipped": reject_zero_byte_files_skipped,
        "quality_input_rows": totals[0],
        "quality_valid_rows": totals[1],
        "quality_reject_rows": totals[2],
        "total_bytes": sum(item["bytes"] for item in manifest_files),
        "transferred_bytes": transfer_bytes,
        "files": manifest_files,
        "staging_root": stage,
    }

    verify_code = r'''
import glob, hashlib, json, os, sys
m = json.load(sys.stdin)
for item in m["files"]:
    target = item.get("staged_target") or item["target"]
    path = "/" + target
    if not os.path.isfile(path) or os.path.getsize(path) != item["bytes"]:
        raise SystemExit("MISSING_OR_SIZE_MISMATCH: " + path)
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != item["sha256"]:
        raise SystemExit("SHA256_MISMATCH: " + path)
root = m["staging_root"]
quality = glob.glob(root + "/output/pig/quality_summary/quality_*.csv")
flume = [p for p in glob.glob(root + "/logs/flume/*") if os.path.isfile(p)]
parts = set()
for p in glob.glob("/air_quality/curated/measurements/year=*/parameter_code=*"):
    match = __import__("re").search(r"/year=(\d{4})/parameter_code=(\d+)$", p)
    if match:
        parts.add((int(match.group(1)), match.group(2)))
expected = {(y, c) for y in m["years"] for c in m["parameter_codes"]}
if parts != expected or len(quality) != 18 or len(flume) != 18:
    raise SystemExit("THREE_YEAR_STAGE_SCOPE_MISMATCH")
print("THREE_YEAR_STAGE_SHA256_PASS files=" + str(len(m["files"])))
print("THREE_YEAR_CURATED_PARTITIONS_PASS count=" + str(len(parts)))
print("THREE_YEAR_QUALITY_PASS count=" + str(len(quality)))
print("THREE_YEAR_FLUME_PASS count=" + str(len(flume)))
'''
    result = docker_exec(
        args.container, ["python3", "-c", verify_code],
        input_bytes=json.dumps(manifest).encode("utf-8"),
    )
    print(result.strip())

    manifest_path = evidence / "stage_manifest.json"
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    with (evidence / "quality_summary.tsv").open(
        "w", encoding="utf-8", newline=""
    ) as stream:
        stream.write(
            "year\tparameter_code\tfile_name\tinput_rows\tvalid_rows\t"
            "reject_rows\tduplicate_candidates\thdfs_path\n"
        )
        for row in sorted(
            quality_rows, key=lambda item: (item["year"], item["parameter_code"])
        ):
            stream.write(
                f"{row['year']}\t{row['parameter_code']}\t{row['file_name']}\t"
                f"{row['input_rows']}\t{row['valid_rows']}\t{row['reject_rows']}\t"
                f"{row['duplicate_candidates']}\t{row['hdfs_path']}\n"
            )

    run([
        "docker", "cp", str(manifest_path),
        args.container + ":" + stage + "/stage_manifest.json",
    ])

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
for rel in output/pig/quality_summary logs/flume reject/hourly; do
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
echo "PRESERVED_PREVIOUS_QUALITY_FLUME_REJECT=$BACKUP"
echo "CURATED_LEFT_IN_PLACE=1"
'''
    docker_exec(
        args.container,
        ["bash", "-lc", swap_script, "stage", stage, run_id],
    )

    print("EVIDENCE_DIR=" + str(evidence))
    print("MANIFEST=" + str(manifest_path))
    print("CURATED_REUSED_WITH_SHA256=1")
    print("TV3_TO_DOCKER_THREE_YEAR_STAGE_COMPLETED")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print("TV3_THREE_YEAR_STAGE_FAILED: " + str(exc), file=sys.stderr)
        sys.exit(1)
