import time
import psycopg
from rich.console import Console
from rich.table import Table

console = Console()
PG_DSN = "postgresql://postgres:pgpassword@127.0.0.1:15432/appdb"


def run_post_load_ddl():
    """Execute 02_post_load.sql statements outside a transaction block (required for CONCURRENTLY & VACUUM)."""
    with open("sql/target/02_post_load.sql") as f:
        raw_sql = f.read()

    # Strip comments and split statements
    lines = [line for line in raw_sql.splitlines() if not line.strip().startswith("--")]
    statements = [stmt.strip() for stmt in "\n".join(lines).split(";") if stmt.strip()]

    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        for stmt in statements:
            preview = stmt.splitlines()[0][:65]
            t0 = time.perf_counter()
            conn.execute(stmt)
            console.print(f"[green]✓[/green] {preview}... ({time.perf_counter() - t0:.2f}s)")


def sync_identity_sequences():
    """Find all IDENTITY/SERIAL sequences in public schema and fast-forward to MAX(pk)."""
    seq_table = Table(title="PostgreSQL Sequence Synchronization")
    seq_table.add_column("Table", style="bold")
    seq_table.add_column("Column")
    seq_table.add_column("Sequence Name")
    seq_table.add_column("Synced Value", justify="right")

    query = """
    SELECT
        c.relname AS table_name,
        a.attname AS column_name,
        pg_get_serial_sequence(format('%I.%I', n.nspname, c.relname), a.attname) AS seq_name
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_attribute a ON a.attrelid = c.oid
    WHERE n.nspname = 'public'
      AND c.relkind = 'r'
      AND a.attnum > 0
      AND NOT a.attisdropped
      AND pg_get_serial_sequence(format('%I.%I', n.nspname, c.relname), a.attname) IS NOT NULL;
    """

    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        rows = conn.execute(query).fetchall()
        for tbl, col, seq in rows:
            res = conn.execute(
                f"SELECT setval(%s, COALESCE((SELECT MAX({col}) FROM {tbl}), 1), true);",
                (seq,),
            ).fetchone()
            seq_table.add_row(tbl, col, seq, f"{res[0]:,}")

    console.print(seq_table)


def main():
    console.rule("[bold yellow]Phase 2: Post-Load Hardening & Cutover Sync[/bold yellow]")
    run_post_load_ddl()
    sync_identity_sequences()


if __name__ == "__main__":
    main()
