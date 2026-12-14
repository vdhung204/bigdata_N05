#!/usr/bin/env bash
set -euo pipefail

scope=\${1:-sample}
case "$scope" in
  full)
    n=36
    bytes=45905751710
    read -r dirs files actual path <<< "$(hdfs dfs -count /air_quality/raw/hourly)"
    [[ $files == "$n" && $actual == "$bytes" ]] || {
      echo "Hourly full mismatch: expected $n files / $bytes bytes, got $files files / $actual bytes" >&2
      exit 1
    }
    ;;
  sample|sample_pm)
    pm25=/air_quality/raw/hourly/year=2020/parameter_code=88101/hourly_88101_2020.csv
    pm25_expected=2078803463
    pm25_actual=$(hdfs dfs -stat '%b' "$pm25")
    [[ "$pm25_actual" == "$pm25_expected" ]] || {
      echo "PM2.5 sample size mismatch: expected $pm25_expected, got $pm25_actual" >&2
      exit 1
    }

    if [[ "$scope" == sample_pm ]]; then
      pm10=/air_quality/raw/hourly/year=2020/parameter_code=81102/hourly_81102_2020.csv
      data_root=\${AQ_DATA_ROOT:-$HOME/air_quality_data}
      pm10_zip="$data_root/downloads/hourly_81102_2020.zip"
      [[ -s "$pm10_zip" ]] || {
        echo "Missing verified PM10 source ZIP: $pm10_zip" >&2
        exit 1
      }
      pm10_expected=$(python3 - "$pm10_zip" <<'PY'
import sys
import zipfile

path = sys.argv[1]
with zipfile.ZipFile(path) as archive:
    members = [item for item in archive.infolist() if not item.is_dir()]
    if len(members) != 1 or members[0].filename != "hourly_81102_2020.csv":
        raise SystemExit("Unexpected PM10 ZIP members")
    print(members[0].file_size)
PY
)
      pm10_actual=$(hdfs dfs -stat '%b' "$pm10")
      [[ "$pm10_actual" == "$pm10_expected" ]] || {
        echo "PM10 sample size mismatch: expected $pm10_expected, got $pm10_actual" >&2
        exit 1
      }
      echo "PM10 sample verified: $pm10_actual bytes"
    fi
    ;;
  *)
    echo 'Use sample, sample_pm or full' >&2
    exit 2
    ;;
esac

read -r dirs files actual path <<< "$(hdfs dfs -count /air_quality/raw/daily_aqi)"
[[ $files == 6 && $actual == 158120402 ]] || {
  echo "Daily AQI mismatch: expected 6 files / 158120402 bytes, got $files files / $actual bytes" >&2
  exit 1
}
read -r dirs files actual path <<< "$(hdfs dfs -count /air_quality/metadata)"
[[ $files == 2 && $actual == 166715936 ]] || {
  echo "Metadata mismatch: expected 2 files / 166715936 bytes, got $files files / $actual bytes" >&2
  exit 1
}
hdfs fsck /air_quality | tee /dev/stderr | grep -F 'Status: HEALTHY' || exit 1
echo "TV2_VERIFY_OK scope=$scope"
