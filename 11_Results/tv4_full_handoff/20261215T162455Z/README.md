# TV4 full-data handoff to TV5

- Run ID: 20261215T162455Z
- Source scope: 2023-2025 x six EPA parameter codes (18 partitions).
- Hive runtime: Apache Hive 4.0.1 in Docker Compose.
- Container output: /air_quality/output/dashboard/
- Host export directory: 11_Results/TV4_DASHBOARD_EXPORT_FULL_20261215T162455Z
- Evidence: 10_Evidence/TV4/full_export_20261215T162455Z/

The six directories below are the TV5 Parquet contract:
dashboard_kpi, dashboard_station_map, dashboard_trend,
dashboard_aqi_events, dashboard_data_quality, dashboard_pipeline_status.

The Parquet payload is intentionally excluded from GitHub. Share the host export
directory with TV5 through the team's agreed storage channel.
