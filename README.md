# pg-live-cutover

Zero-downtime MySQL 8.4 to PostgreSQL 17 migration and live CDC cutover toolkit.

## Quickstart

- make up: Start isolated MySQL, PostgreSQL, Redpanda, and Debezium containers
- make status: Verify container health, WAL level, and binlog coordinates
- make demo: Run preflight audit, parallel bulk load, live CDC cutover, and SHA-256 verification
- make nuke: Remove all containers, volumes, and local data before deleting the folder
