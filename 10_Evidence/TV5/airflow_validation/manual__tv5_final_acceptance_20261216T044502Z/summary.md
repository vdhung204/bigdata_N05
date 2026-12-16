# Airflow read-only acceptance — TV4 existing 18-partition handoff

- DAG: epa_air_quality_pipeline
- Airflow run: manual__tv5_final_acceptance_20261216T044502Z
- Source handoff: 20261215T162455Z
- Status: SUCCESS
- Scope: 18 partitions: 2023-2025 x six EPA parameter codes
- Input / valid rows: 89,363,969 / 89,363,969
- Reject rows: 0
- Duplicate candidates: 0

## Validation tasks

- hdfs: SUCCESS
- hive: SUCCESS
- dashboard: SUCCESS
- flume: SUCCESS

## Execution boundary
This run only reads existing HDFS, Hive, Flume JSONL and Dashboard Parquet. It does not run ingestion, JDBC import, Flume agent, Pig, Hive writes or Dashboard export.
Hive TV4 uses Docker named volume file:/air_quality; this is not proof Hive reads WSL HDFS.
