.PHONY: up down status nuke

up:
	docker compose up -d
	docker compose ps

down:
	docker compose stop

status:
	@docker compose ps
	@echo "--- PostgreSQL Target ---"
	@psql "postgresql://postgres:pgpassword@127.0.0.1:15432/appdb" -c "SELECT version(), current_setting('wal_level');"
	@echo "--- MySQL Source Binlog ---"
	@docker compose exec -T source-mysql mysql -uroot -prootpassword -e "SHOW BINARY LOG STATUS;"
	@echo "--- Debezium Connect ---"
	@curl -s http://127.0.0.1:18083/ | jq .

# Run before deleting ~/sandbox/pg-live-cutover to leave zero Docker residue
nuke:
	docker compose down -v --rmi all --remove-orphans
	rm -rf .data/* .venv
