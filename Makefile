.PHONY: up down status preflight triage demo nuke

up:
	docker compose up -d
	docker compose ps

down:
	docker compose stop

status:
	@docker compose ps
	@psql "postgresql://postgres:pgpassword@127.0.0.1:15432/appdb" -c "SELECT version(), current_setting('wal_level');"
	@docker compose exec -T source-mysql mysql -uroot -prootpassword -e "SHOW BINARY LOG STATUS;"
	@curl -s http://127.0.0.1:18083/ | jq .

preflight:
	uv run python src/pg_cutover/preflight.py --target-env linux --scale-factor 20000

triage:
	uv run python src/pg_cutover/lag_triage.py

demo:
	uv run python src/pg_cutover/preflight.py --target-env linux
	uv run python src/pg_cutover/bulk_loader.py --workers 4 --target-env linux
	uv run python src/pg_cutover/cutover.py
	uv run python src/pg_cutover/workload_sim.py --rate 20 --duration 10
	uv run python src/pg_cutover/cdc_sync.py --freeze-cutover
	uv run python src/pg_cutover/verifier.py

nuke:
	docker compose down -v --rmi all --remove-orphans
	rm -rf .data/* .venv

benchmark:
	uv run python benchmarks/run_benchmark.py --workers-list 1,2,4,8 --target-env linux
