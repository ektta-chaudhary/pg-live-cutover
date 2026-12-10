import hashlib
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


def hash_mysql_table(table: str, pk: str, cols: list[str]) -> tuple[int, str]:
    conn = pymysql.connect(**MYSQL_CFG)
    h = hashlib.sha256()
    count = 0
    try:
        with conn.cursor(pymysql.cursors.SSCursor) as cur:
            cur.execute(f"SELECT {', '.join(cols)} FROM {table} ORDER BY {pk}")
            for row in cur:
                # Normalize row values into canonical pipe-delimited UTF-8 string
                canonical = "|".join(str(v) for v in row).encode("utf-8")
                h.update(canonical)
                count += 1
        return count, h.hexdigest()[:16]
    finally:
        conn.close()


def hash_pg_table(table: str, pk: str, cols: list[str]) -> tuple[int, str]:
    h = hashlib.sha256()
    count = 0
    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            # Format timestamps in UTC without offset suffix to match MySQL canonical string
            select_exprs = [
                f"to_char({c} AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')"
                if c in ("created_at", "updated_at")
                else c
                for c in cols
            ]
            cur.execute(f"SELECT {', '.join(select_exprs)} FROM {table} ORDER BY {pk}")
            for row in cur:
                canonical = "|".join(str(v) for v in row).encode("utf-8")
                h.update(canonical)
                count += 1
    return count, h.hexdigest()[:16]


def main():
    console.rule("[bold green]Phase 3: Cross-Engine SHA-256 Data Integrity Audit[/bold green]")
    checks = [
        ("customers", "customer_id", ["customer_id", "email", "full_name", "tier", "created_at", "updated_at"]),
        ("orders", "order_id", ["order_id", "customer_id", "order_total", "status", "created_at", "updated_at"]),
    ]

    report = Table(title="Row Count & SHA-256 Digest Comparison")
    report.add_column("Table", style="bold")
    report.add_column("MySQL Rows", justify="right")
    report.add_column("Postgres Rows", justify="right")
    report.add_column("MySQL Digest")
    report.add_column("Postgres Digest")
    report.add_column("Status")

    for tbl, pk, cols in checks:
        m_cnt, m_hash = hash_mysql_table(tbl, pk, cols)
        p_cnt, p_hash = hash_pg_table(tbl, pk, cols)
        ok = (m_cnt == p_cnt) and (m_hash == p_hash)
        status = "[bold green]MATCH[/bold green]" if ok else "[bold red]DRIFT[/bold red]"
        report.add_row(tbl, f"{m_cnt:,}", f"{p_cnt:,}", m_hash, p_hash, status)

    console.print(report)


if __name__ == "__main__":
    main()
