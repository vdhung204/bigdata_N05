#!/usr/bin/env bash
set -euo pipefail
scope=${1:-sample}
case "$scope" in
  full) n=36; bytes=45905751710;;
  sample) n=1; bytes=2078803463;;
  *) echo 'Use sample or full' >&2; exit 2;;
esac
if [[ "$scope" == full ]]; then
 read -r dirs files actual path <<< "$(hdfs dfs -count /air_quality/raw/hourly)"
 [[ $files == "$n" && $actual == "$bytes" ]]
else
 [[ $(hdfs dfs -stat '%b' /air_quality/raw/hourly/year=2020/parameter_code=88101/hourly_88101_2020.csv) == "$bytes" ]]
fi
read -r dirs files actual path <<< "$(hdfs dfs -count /air_quality/raw/daily_aqi)"
[[ $files == 6 && $actual == 158120402 ]]
read -r dirs files actual path <<< "$(hdfs dfs -count /air_quality/metadata)"
[[ $files == 2 && $actual == 166715936 ]]
hdfs fsck /air_quality | tee /dev/stderr | grep -F 'Status: HEALTHY' || exit 1
echo TV2_VERIFY_OK
