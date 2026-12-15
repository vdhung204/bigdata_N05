# TV4 full deployment: TV3 HDFS -> Hive Docker -> TV5 Parquet

## Purpose

This is the production run path for TV4. It extends the already-executed PM2.5 2020 sample to the complete 36-partition scope (2020-2025 x six EPA parameter codes). It does not rerun the 35 TV3 Pig jobs and does not re-import the three JDBC CSV tables.

## What the one-command runner does

1. Reads the completed TV3 outputs from the local WSL HDFS:
   - `/air_quality/curated/measurements/year=YYYY/parameter_code=XXXXX/`
   - `/air_quality/output/pig/quality_summary/`
   - `/air_quality/logs/flume/`
   - `/air_quality/reject/hourly/` when reject part files exist.
2. Requires exactly 36 curated partitions, 36 quality summary CSVs and 36 top-level Flume logs. It parses all 36 quality summaries and checks `input_rows = valid_rows + reject_rows`.
3. Streams files from HDFS to a unique temporary directory inside the Docker named volume. It does not create another 38+ GB staging copy on the WSL host.
4. Computes SHA-256 while streaming and verifies every staged file's size and SHA-256 inside the container.
5. Only after verification, swaps the live curated/quality/Flume/reject directories. The previous sample inputs are preserved under `/air_quality/_handoff_backups/<run_id>/`; no named volume is deleted.
6. Reuses existing `dim_site`, `dim_monitor` and `fact_daily_summary`; it does not reload JDBC. It refreshes AQI events from the existing Daily AQI fact, then runs Hourly fact loading, time aggregation, spatial analysis, quality aggregation and all six Dashboard Parquet exports.
7. Runs the full 36-partition assertions and the independent 14,326-event Daily AQI CSV comparison.
8. Copies the six Parquet datasets to `11_Results/TV4_DASHBOARD_EXPORT_FULL_<run_id>/` for TV5. It writes counts and SHA-256 evidence and pushes compact TV3/TV4 logs and reports to this branch. The Parquet payload itself is excluded from GitHub.

## Run

Run from WSL2 Ubuntu at the repository root, on branch `feat/tv3-full-hive-verification-20261215`:

```bash
git fetch origin
git switch --track origin/feat/tv3-full-hive-verification-20261215
git pull --ff-only
bash 07_Hive/docker/run_tv4_pipeline_and_push.sh
```

If the local checkout already has uncommitted TV3/TV4 evidence, preserve it before switching branches. Do not reset or clean the working tree.

## Output and handoff

- Host run log: `10_Evidence/TV4/host_runs/`
- HDFS-to-Docker manifest and quality reconciliation: `10_Evidence/TV4/tv3_full_stage_<run_id>/`
- Hive logs, full assertions and AQI comparison: `10_Evidence/TV4/tv3_full_<timestamp>/`
- Parquet checksums and counts: `10_Evidence/TV4/full_export_<run_id>/`
- TV5 handoff note: `11_Results/tv4_full_handoff/<run_id>/README.md`
- Six Parquet directories for TV5: `11_Results/TV4_DASHBOARD_EXPORT_FULL_<run_id>/`

The six required directory names are `dashboard_kpi`, `dashboard_station_map`, `dashboard_trend`, `dashboard_aqi_events`, `dashboard_data_quality` and `dashboard_pipeline_status`.

## Safety and storage

- The runner checks free space in the Docker volume before transfer.
- If the 36/36 source scope or any checksum fails, the temporary stage is removed and the existing live sample inputs remain unchanged.
- Previous inputs and previous Dashboard exports are preserved under `/air_quality/_handoff_backups/<run_id>/`.
- Do not run `docker compose down -v`; it deletes the named volumes.
- The Hive container reads `file:/air_quality/...` in its Docker volume. This is a Docker-volume deployment, not a claim that Hive is directly querying the TV3 NameNode.
- Full Parquet data is not committed to GitHub. Share the host export directory with TV5 through the team's agreed file-sharing channel.
