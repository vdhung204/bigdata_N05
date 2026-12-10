#!/usr/bin/env bash
set -euo pipefail

# Giai nen TV4_JDBC_DATA.zip, kiem tra SHA256SUMS va nap 3 CSV len /air_quality/jdbc/
# Khong dung -f de tranh ghi de du lieu da co ma chua doi chieu.

if [[ $# -lt 1 ]]; then
    echo "Usage: bash $0 /path/to/TV4_JDBC_DATA.zip [extract_dir]" >&2
    exit 2
fi

ZIP_PATH="$1"
INPUT_DIR="${2:-$HOME/n05_jdbc_input}"

test -f "$ZIP_PATH"
mkdir -p "$INPUT_DIR"
unzip -n "$ZIP_PATH" -d "$INPUT_DIR"

(
    cd "$INPUT_DIR"
    sha256sum -c SHA256SUMS
)

hdfs dfs -mkdir -p /air_quality/jdbc

for csv_name in aqs_sites.csv aqs_monitors.csv daily_aqi_by_county.csv; do
    src="$INPUT_DIR/$csv_name"
    dst="/air_quality/jdbc/$csv_name"
    test -f "$src"
    if hdfs dfs -test -e "$dst"; then
        echo "EXISTS ON HDFS (skipped, verify manually before replacing): $dst"
    else
        hdfs dfs -put "$src" "$dst"
        echo "UPLOADED: $dst"
    fi
done

hdfs dfs -ls /air_quality/jdbc
echo "TV4_JDBC_HDFS_OK"
