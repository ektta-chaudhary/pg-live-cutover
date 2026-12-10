import json
import hashlib
import sys
from pathlib import Path
import pymysql
import psycopg
from rich.console import Console
from rich.table import Table

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pg_cutover.catalog import MYSQL_CFG, TableMeta, discover_schema

console = Console()
PG_DSN = "postgresql://postgres:pgpassword@127.0.0.1:15432/appdb"


def hash_mysql_table(meta: TableMeta) -> tuple[int, str]:
    conn = pymysql.connect(**MYSQL_CFG)
    h = hashlib.sha256()
    count = 0
    order_clause = f"ORDER BY {", ".join(meta.pk_columns)}" if meta.pk_columns else f"ORDER BY {", ".join(meta.columns)}"
    try:
        with conn.cursor(pymysql.cursors.SSCursor) as cur:
            cur.execute(f"SELECT {", ".join(meta.columns)} FROM {meta.name} {order_clause}")
            for row in cur:
                norm = []
                for v in row:
                    if isinstance(v, (dict, list)):
                        norm.append(json.dumps(v, sort_keys=True))
                    elif isinstance(v, str) and v.startswith(("{", "[")):
                        try:
                            norm.append(json.dumps(json.loads(v), sort_keys=True))
                        except Exception:
                            norm.append(v)
                    else:
                        norm.append(str(v))
                h.update("|".join(norm).encode("utf-8"))
                count += 1
        return count, h.hexdigest()[:16]
    finally:
        conn.close()


def hash_pg_table(meta: TableMeta) -> tuple[int, str]:
    h = hashlib.sha256()
    count = 0
    ts_set = set(meta.timestamp_columns)
    order_clause = f"ORDER BY {", ".join(meta.pk_columns)}" if meta.pk_columns else f"ORDER BY {", ".join(meta.columns)}"
    select_exprs = [
        f"to_char({c} AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')" if c in ts_set else c
        for c in meta.columns
    ]
    with psycopg.connect(PG_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT {", ".join(select_exprs)} FROM {meta.name} {order_clause}")
            for row in cur:
                norm = []
                for v in row:
                    if isinstance(v, (dict, list)):
                        norm.append(json.dumps(v, sort_keys=True))
                    elif isinstance(v, str) and v.startswith(("{", "[")):
                        try:
                            norm.append(json.dumps(json.loads(v), sort_keys=True))
                        except Exception:
                            norm.append(v)
                    else:
                        norm.append(str(v))
                h.update("|".join(norm).encode("utf-8"))
                count += 1
    return count, h.hexdigest()[:16]


def main():
    console.rule("[bold green]Dynamic Catalog Cross-Engine SHA-256 Audit[/bold green]")
    metas = discover_schema("appdb")

    report = Table(title="Row Count & SHA-256 Digest Comparison (Auto-Discovered)")
    report.add_column("Table", style="bold")
    report.add_column("PK / Key Mode")
    report.add_column("MySQL Rows", justify="right")
    report.add_column("Postgres Rows", justify="right")
    report.add_column("MySQL Digest")
    report.add_column("Postgres Digest")
    report.add_column("Status")

    for m in metas:
        m_cnt, m_hash = hash_mysql_table(m)
        p_cnt, p_hash = hash_pg_table(m)
        ok = (m_cnt == p_cnt) and (m_hash == p_hash)
        status = "[bold green]MATCH[/bold green]" if ok else "[bold red]DRIFT[/bold red]"
        pk_label = ", ".join(m.pk_columns) if m.pk_columns else "KEYLESS"
        report.add_row(m.name, pk_label, f"{m_cnt:,}", f"{p_cnt:,}", m_hash, p_hash, status)

    console.print(report)


if __name__ == "__main__":
    main()
