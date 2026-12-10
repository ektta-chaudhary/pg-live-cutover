import csv
import io
import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
import click
import pymysql
import psycopg
from rich.console import Console
from rich.table import Table

console = Console()

MYSQL_CFG = {
    "host": "127.0.0.1",
    "port": 13306,
    "user": "root",
    "password": "rootpassword",
    "database": "appdb",
    "charset": "utf8mb4",
}

PG_DSN = "postgresql://postgres:pgpassword@127.0.0.1:15432/appdb"


def pin_mysql_binlog_position() -> dict:
    """Capture exact binlog file, position, and GTID set before bulk reading."""
    conn = pymysql.connect(**MYSQL_CFG)
    try:
        with conn.cursor() as cur:
            cur.execute("SHOW BINARY LOG STATUS")
            row = cur.fetchone()
            return {
                "binlog_file": row[0],
                "binlog_pos": row[1],
                "executed_gtid_set": row[4],
            }
    finally:
        conn.close()


def get_pk_bounds(table: str, pk_col: str) -> tuple[int, int]:
    conn = pymysql.connect(**MYSQL_CFG)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT MIN({pk_col}), MAX({pk_col}) FROM {table}")
            return cur.fetchone()
    finally:
        conn.close()


def copy_pk_chunk(
    table: str,
    pk_col: str,
    columns: list[str],
    start_id: int,
    end_id: int,
    target_env: str,
) -> int:
    """Read a PK interval from MySQL and stream via PostgreSQL COPY FROM STDIN."""
    mysql_conn = pymysql.connect(**MYSQL_CFG)
    pg_conn = psycopg.connect(PG_DSN)
    col_list = ", ".join(columns)

    try:
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")

        with mysql_conn.cursor(pymysql.cursors.SSCursor) as mcur:
            sql = (
                f"SELECT {col_list} FROM {table} "
                f"WHERE {pk_col} >= %s AND {pk_col} <= %s ORDER BY {pk_col}"
            )
            mcur.execute(sql, (start_id, end_id))
            row_count = 0
            for row in mcur:
                writer.writerow(row)
                row_count += 1

        if row_count == 0:
            return 0

        buf.seek(0)
        # Note: COPY ... FROM STDIN works on both self-managed Linux and AWS RDS (rds_superuser)
        copy_sql = f"COPY {table} ({col_list}) FROM STDIN WITH (FORMAT csv)"
        with pg_conn.cursor() as pcur:
            if target_env == "rds":
                pcur.execute("SET LOCAL synchronous_commit = off;")
            with pcur.copy(copy_sql) as copy:
                copy.write(buf.getvalue())
        pg_conn.commit()
        return row_count
    finally:
        mysql_conn.close()
        pg_conn.close()


def load_table_parallel(table: str, pk_col: str, columns: list[str], workers: int, target_env: str) -> tuple[int, float]:
    t0 = time.perf_counter()
    min_id, max_id = get_pk_bounds(table, pk_col)
    if min_id is None:
        return 0, 0.0

    span = max_id - min_id + 1
    step = max(1, (span + workers - 1) // workers)
    ranges = []
    cur = min_id
    while cur <= max_id:
        ranges.append((cur, min(max_id, cur + step - 1)))
        cur += step

    total_rows = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [
            pool.submit(copy_pk_chunk, table, pk_col, columns, lo, hi, target_env)
            for lo, hi in ranges
        ]
        for fut in as_completed(futures):
            total_rows += fut.result()

    elapsed = time.perf_counter() - t0
    return total_rows, elapsed


@click.command()
@click.option("--workers", default=4, show_default=True, help="Parallel PK-range workers per table.")
@click.option(
    "--target-env",
    type=click.Choice(["linux", "windows", "rds"]),
    default="linux",
    show_default=True,
    help="Target environment adapter.",
)
def main(workers: int, target_env: str):
    console.rule(f"[bold cyan]Parallel Bulk Load (workers={workers}, target={target_env})[/bold cyan]")

    # 1. Pin CDC start offset BEFORE reading data
    offset = pin_mysql_binlog_position()
    with open("cdc_offset.json", "w") as f:
        json.dump(offset, f, indent=2)
    console.print(f"[green]Pinned MySQL CDC Offset:[/green] {offset['binlog_file']}:{offset['binlog_pos']} (GTID: {offset['executed_gtid_set']})")

    # 2. Truncate target tables for clean idempotent runs
    with psycopg.connect(PG_DSN, autocommit=True) as pg:
        pg.execute("TRUNCATE TABLE orders, customers RESTART IDENTITY CASCADE;")

    # 3. Load parent then child tables in parallel PK chunks
    plan = [
        ("customers", "customer_id", ["customer_id", "email", "full_name", "tier", "created_at", "updated_at"]),
        ("orders", "order_id", ["order_id", "customer_id", "order_total", "status", "created_at", "updated_at"]),
    ]

    summary = Table(title="Bulk Load Throughput")
    summary.add_column("Table", style="bold")
    summary.add_column("Rows Loaded", justify="right")
    summary.add_column("Duration (s)", justify="right")
    summary.add_column("Rows / sec", justify="right")

    for tbl, pk, cols in plan:
        rows, secs = load_table_parallel(tbl, pk, cols, workers, target_env)
        rate = f"{rows / secs:,.0f}" if secs > 0 else "N/A"
        summary.add_row(tbl, f"{rows:,}", f"{secs:.3f}", rate)

    console.print(summary)


if __name__ == "__main__":
    main()
