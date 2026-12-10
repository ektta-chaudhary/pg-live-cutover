import csv
import io
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import click
import pymysql
import psycopg
from rich.console import Console
from rich.table import Table

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pg_cutover.catalog import MYSQL_CFG, TableMeta, discover_schema

console = Console()
PG_DSN = "postgresql://postgres:pgpassword@127.0.0.1:15432/appdb"


def pin_mysql_binlog_position() -> dict:
    conn = pymysql.connect(**MYSQL_CFG)
    try:
        with conn.cursor() as cur:
            cur.execute("SHOW BINARY LOG STATUS")
            row = cur.fetchone()
            return {"binlog_file": row[0], "binlog_pos": row[1], "executed_gtid_set": row[4]}
    finally:
        conn.close()


def stream_query_to_pg(sql: str, params: tuple, table: str, col_list: str, target_env: str) -> int:
    mysql_conn = pymysql.connect(**MYSQL_CFG)
    pg_conn = psycopg.connect(PG_DSN)
    try:
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")
        with mysql_conn.cursor(pymysql.cursors.SSCursor) as mcur:
            mcur.execute(sql, params)
            row_count = 0
            for row in mcur:
                writer.writerow(["" if v is None else v for v in row])
                row_count += 1
        if row_count == 0:
            return 0
        buf.seek(0)
        copy_sql = f"COPY {table} ({col_list}) FROM STDIN WITH (FORMAT csv, NULL '')"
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


def load_table_dynamic(meta: TableMeta, workers: int, target_env: str) -> tuple[int, float, str]:
    t0 = time.perf_counter()
    col_list = ", ".join(meta.columns)

    # Single-column integer PK -> parallel PK range chunking
    if len(meta.pk_columns) == 1:
        pk = meta.pk_columns[0]
        mconn = pymysql.connect(**MYSQL_CFG)
        try:
            with mconn.cursor() as cur:
                cur.execute(f"SELECT MIN({pk}), MAX({pk}) FROM {meta.name}")
                min_id, max_id = cur.fetchone()
        finally:
            mconn.close()

        if min_id is None:
            return 0, 0.0, "empty"

        if isinstance(min_id, int):
            step = max(1, (max_id - min_id + 1 + workers - 1) // workers)
            ranges = []
            cur_id = min_id
            while cur_id <= max_id:
                ranges.append((cur_id, min(max_id, cur_id + step - 1)))
                cur_id += step

            total = 0
            with ThreadPoolExecutor(max_workers=workers) as pool:
                sql = f"SELECT {col_list} FROM {meta.name} WHERE {pk} >= %s AND {pk} <= %s ORDER BY {pk}"
                futs = [pool.submit(stream_query_to_pg, sql, r, meta.name, col_list, target_env) for r in ranges]
                for f in as_completed(futs):
                    total += f.result()
            return total, time.perf_counter() - t0, f"PK-range ({len(ranges)} chunks)"

    # Keyless or composite PK -> single-stream full table copy
    sql = f"SELECT {col_list} FROM {meta.name}"
    total = stream_query_to_pg(sql, (), meta.name, col_list, target_env)
    return total, time.perf_counter() - t0, "single-stream (keyless/composite)"


@click.command()
@click.option("--workers", default=4, show_default=True)
@click.option("--target-env", type=click.Choice(["linux", "windows", "rds"]), default="linux", show_default=True)
def main(workers: int, target_env: str):
    console.rule(f"[bold cyan]Catalog-Driven Parallel Bulk Load (workers={workers}, target={target_env})[/bold cyan]")
    offset = pin_mysql_binlog_position()
    with open("cdc_offset.json", "w") as f:
        json.dump(offset, f, indent=2)

    metas = discover_schema("appdb")
    console.print(f"[green]Discovered {len(metas)} tables from information_schema:[/green] {[m.name for m in metas]}")

    with psycopg.connect(PG_DSN, autocommit=True) as pg:
        for m in metas:
            pg.execute(m.pre_load_ddl)
        tbl_names = ", ".join(reversed([m.name for m in metas]))
        pg.execute(f"TRUNCATE TABLE {tbl_names} RESTART IDENTITY CASCADE;")

    summary = Table(title="Dynamic Catalog Bulk Load Throughput")
    summary.add_column("Table", style="bold")
    summary.add_column("Strategy")
    summary.add_column("Rows Loaded", justify="right")
    summary.add_column("Duration (s)", justify="right")
    summary.add_column("Rows / sec", justify="right")

    for m in metas:
        rows, secs, strategy = load_table_dynamic(m, workers, target_env)
        rate = f"{rows / secs:,.0f}" if secs > 0 else "N/A"
        summary.add_row(m.name, strategy, f"{rows:,}", f"{secs:.3f}", rate)

    console.print(summary)


if __name__ == "__main__":
    main()
