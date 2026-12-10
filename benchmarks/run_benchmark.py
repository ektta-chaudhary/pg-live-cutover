import sys
import time
from pathlib import Path
import click
import psycopg
from rich.console import Console
from rich.table import Table

# Allow importing load_table_parallel from src/pg_cutover
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pg_cutover.bulk_loader import PG_DSN, load_table_parallel
from pg_cutover.cutover import run_post_load_ddl, sync_identity_sequences

console = Console()

TABLES = [
    ("customers", "customer_id", ["customer_id", "email", "full_name", "tier", "created_at", "updated_at"]),
    ("orders", "order_id", ["order_id", "customer_id", "order_total", "status", "created_at", "updated_at"]),
]


def reset_target_bare() -> None:
    """Drop post-load constraints/indexes and truncate tables so COPY runs on a bare heap."""
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        conn.execute("ALTER TABLE orders DROP CONSTRAINT IF EXISTS fk_orders_customer;")
        conn.execute("DROP INDEX CONCURRENTLY IF EXISTS uq_customers_email;")
        conn.execute("DROP INDEX CONCURRENTLY IF EXISTS idx_orders_customer_created;")
        conn.execute("TRUNCATE TABLE orders, customers RESTART IDENTITY CASCADE;")


def get_wal_lsn() -> str:
    with psycopg.connect(PG_DSN) as conn:
        return conn.execute("SELECT pg_current_wal_lsn()::text;").fetchone()[0]


def wal_bytes_between(start_lsn: str, end_lsn: str) -> int:
    with psycopg.connect(PG_DSN) as conn:
        return conn.execute(
            "SELECT pg_wal_lsn_diff(%s::pg_lsn, %s::pg_lsn)::bigint;",
            (end_lsn, start_lsn),
        ).fetchone()[0]


@click.command()
@click.option("--workers-list", default="1,2,4,8", show_default=True, help="Comma-separated worker counts to benchmark.")
@click.option("--target-env", type=click.Choice(["linux", "rds"]), default="linux", show_default=True)
def main(workers_list: str, target_env: str):
    worker_counts = [int(w.strip()) for w in workers_list.split(",") if w.strip()]
    console.rule(f"[bold cyan]Multi-Worker Bulk Load Benchmark (target={target_env})[/bold cyan]")

    results = Table(title=f"Worker Concurrency Scaling ({target_env})")
    results.add_column("Workers", justify="right", style="bold")
    results.add_column("Total Rows", justify="right")
    results.add_column("Total Time (s)", justify="right")
    results.add_column("Aggregate Rows/s", justify="right", style="green")
    results.add_column("Speedup vs 1W", justify="right")
    results.add_column("WAL Generated (MB)", justify="right")

    baseline_secs = None

    for workers in worker_counts:
        reset_target_bare()
        lsn_before = get_wal_lsn()
        t0 = time.perf_counter()

        total_rows = 0
        for tbl, pk, cols in TABLES:
            rows, _ = load_table_parallel(tbl, pk, cols, workers=workers, target_env=target_env)
            total_rows += rows

        elapsed = time.perf_counter() - t0
        lsn_after = get_wal_lsn()
        wal_mb = wal_bytes_between(lsn_before, lsn_after) / (1024 * 1024)

        if baseline_secs is None:
            baseline_secs = elapsed
        speedup = baseline_secs / elapsed if elapsed > 0 else 1.0
        agg_rate = total_rows / elapsed if elapsed > 0 else 0.0

        results.add_row(
            str(workers),
            f"{total_rows:,}",
            f"{elapsed:.3f}",
            f"{agg_rate:,.0f}",
            f"{speedup:.2f}x",
            f"{wal_mb:.2f}",
        )

    console.print(results)

    console.print("\n[cyan]Restoring post-load indexes, foreign keys, and synced sequences...[/cyan]")
    run_post_load_ddl()
    sync_identity_sequences()


if __name__ == "__main__":
    main()
