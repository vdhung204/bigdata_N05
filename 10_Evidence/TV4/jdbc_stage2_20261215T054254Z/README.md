# TV4 Stage 2 — JDBC load & Hive validation

- Run ID: `20261215T054254Z`
- Runtime: Hive 4.0.1 in Docker Compose, service `hive4`
- Container: `n05-tv4-hive4-1`
- Container state at preflight: `running`, `OOMKilled=false`
- HiveServer2: TCP port 10000 inside the container returned ready
- Docker host ports used on the TV2/TV4 WSL machine: `11000 -> 10000`, `11002 -> 10002`
- Evidence scope: source checksum/CSV structure, staging, Hive DDL, three JDBC loads, six table row-count assertions

## Source validation

See [stage2_source_validation.tsv](stage2_source_validation.tsv). SHA-256 verification passed for all three source CSVs. The captured terminal output confirms the result of `sha256sum -c`; it does not print the digest values themselves, so no digest values are fabricated here.

## Hive row counts

See [stage2_counts.tsv](stage2_counts.tsv). All six expected staging/core tables match the exact row counts.

## Execution log

See [stage2_execution.log](stage2_execution.log). It is the non-empty terminal output captured from the run; blank Beeline progress lines were omitted, while the SLF4J warnings and final results were retained.

## Scope boundary — not yet full TV4 completion

This run completed JDBC staging and the Daily AQI fact load only. It did **not** execute the AQI event analysis/1-to-1 CSV comparison, the 36-partition Hourly integration, full dashboard analytics, or the final six-table full-data export. Those are subsequent TV4 implementation stages and must not be reported as completed based on this run.
