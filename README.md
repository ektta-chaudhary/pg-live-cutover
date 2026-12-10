# pg-live-cutover

Zero-downtime **MySQL 8.4 -> PostgreSQL 17** migration and live CDC cutover toolkit designed for multi-terabyte (1 TB-5 TB) relational estates. Runs 100% isolated inside a self-contained folder using project-scoped Docker containers, offset localhost ports (`13306`, `15432`, `18083`, `19092`), and a local `uv` Python environment.

## Architecture & Engineering Patterns

- **Pre-Flight Sizing & Privilege Adapter (`src/pg_cutover/preflight.py`):** Validates MySQL `binlog_format=ROW`, `binlog_row_image=FULL`, and `gtid_mode=ON`; adapts `COPY` boundaries for self-managed Linux/Windows (`superuser`) vs. managed AWS RDS (`rds_superuser`); and projects `pg_wal` + 2x index headroom for 1 TB-5 TB tables.
- **Parallel PK-Range Bulk Loader (`src/pg_cutover/bulk_loader.py`):** Pins MySQL binary log coordinates (`cdc_offset.json`) prior to reading and streams primary-key intervals concurrently into bare PostgreSQL tables.
- **Lock-Free Post-Load DDL & Sequence Sync (`src/pg_cutover/cutover.py`):** Builds indexes via `CREATE INDEX CONCURRENTLY`, attaches foreign keys with `NOT VALID` followed by `VALIDATE CONSTRAINT`, runs `VACUUM (FREEZE, ANALYZE)` to set visibility maps, and fast-forwards `IDENTITY` sequences (`setval()`).
- **Live CDC Replay & Freeze-Window Cutover (`src/pg_cutover/cdc_sync.py`):** Replays Debezium 3.0 + Redpanda change events idempotently (`ON CONFLICT DO UPDATE`), briefly sets MySQL to `READ_ONLY` to drain tail events (~3.5s freeze window), and aligns final sequence offsets.
- **SHA-256 Verifier & Lag Triage (`verifier.py`, `lag_triage.py`):** Audits row counts and canonical SHA-256 digests across both engines and inspects Debezium task health, `pg_replication_slots` retained WAL, and `pg_stat_activity` wait events.

## Benchmark Results (Apple M3, 50,359 Rows, `target=rds`)

| Workers | Duration (s) | Throughput (rows/s) | WAL Generated |
| :--- | :--- | :--- | :--- |
| 1 | 0.525s | 95,937 | 2.50 MB |
| 4 | 0.538s | 93,557 | 6.84 MB |
| 8 | 1.377s | 36,578 | 6.81 MB |

> **Takeaway:** On a single unpartitioned table, parallel `COPY` workers contend on heap block extension and generate ~2.7x more Full Page Images (FPIs) in WAL. At multi-terabyte scale, combine multi-worker chunking with partitioned target tables to saturate throughput without single-heap lock contention.

## Quickstart

- `make up` — Start isolated MySQL, PostgreSQL, Redpanda, and Debezium containers
- `make status` — Verify container health, `wal_level=logical`, and MySQL binlog coordinates
- `make demo` — Run full preflight audit, parallel bulk load, live OLTP workload, CDC cutover drain, and SHA-256 verification
- `make benchmark` — Run multi-worker concurrency and WAL generation benchmarks
- `make nuke` — Remove all project containers, networks, volumes, and local data before deleting the folder
