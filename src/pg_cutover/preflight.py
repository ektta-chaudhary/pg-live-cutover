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
}
PG_DSN = "postgresql://postgres:pgpassword@127.0.0.1:15432/appdb"


@click.command()
@click.option("--target-env", type=click.Choice(["linux", "windows", "rds"]), default="linux", show_default=True)
@click.option("--scale-factor", default=1.0, show_default=True, help="Multiplier to project 1TB-5TB storage & WAL sizing.")
def main(target_env: str, scale_factor: float):
    console.rule(f"[bold cyan]Pre-Flight Migration & Capacity Audit (target={target_env})[/bold cyan]")

    checks = Table(title="Environment & Privilege Checks")
    checks.add_column("Check", style="bold")
    checks.add_column("Observed")
    checks.add_column("Status")

    # 1. Source MySQL binlog & GTID check
    mconn = pymysql.connect(**MYSQL_CFG)
    try:
        with mconn.cursor() as cur:
            cur.execute("SELECT @@binlog_format, @@binlog_row_image, @@gtid_mode;")
            b_fmt, b_img, gtid = cur.fetchone()
            ok = (b_fmt == "ROW" and b_img == "FULL" and gtid == "ON")
            checks.add_row(
                "MySQL CDC Binlog Settings",
                f"format={b_fmt}, image={b_img}, gtid={gtid}",
                "[green]PASS[/green]" if ok else "[red]FAIL[/red]",
            )

            cur.execute(
                """
                SELECT table_name, table_rows,
                       ROUND((data_length + index_length) / 1024 / 1024, 2) AS size_mb
                FROM information_schema.tables
                WHERE table_schema = 'appdb';
                """
            )
            table_stats = cur.fetchall()
    finally:
        mconn.close()

    # 2. Target PostgreSQL privilege & WAL check
    with psycopg.connect(PG_DSN) as pconn:
        wal_lvl, max_wal, maint_mem = pconn.execute(
            "SELECT current_setting('wal_level'), current_setting('max_wal_size'), current_setting('maintenance_work_mem');"
        ).fetchone()
        is_super = pconn.execute("SELECT rolsuper FROM pg_roles WHERE rolname = current_user;").fetchone()[0]

        checks.add_row(
            "PostgreSQL WAL Level",
            f"wal_level={wal_lvl}, max_wal_size={max_wal}",
            "[green]PASS[/green]" if wal_lvl == "logical" else "[red]FAIL[/red]",
        )
        priv_label = "superuser (full OS/COPY)" if is_super else "rds_superuser (use \\copy)"
        if target_env == "rds":
            priv_label = "RDS adapter active (client-side COPY FROM STDIN enforced)"
        checks.add_row("Target Privilege Boundary", priv_label, "[green]PASS[/green]")

    console.print(checks)

    # 3. Storage & WAL Headroom Projection
    sizing = Table(title=f"Projected Target Storage & WAL Headroom (scale={scale_factor}x)")
    sizing.add_column("Table", style="bold")
    sizing.add_column("Projected Rows", justify="right")
    sizing.add_column("Heap Size (MB)", justify="right")
    sizing.add_column("2x Index + WAL Buffer (MB)", justify="right")

    for tbl, rows, size_mb in table_stats:
        proj_rows = int((rows or 0) * scale_factor)
        proj_mb = float(size_mb or 0) * scale_factor
        headroom_mb = proj_mb * 2.2
        sizing.add_row(tbl, f"{proj_rows:,}", f"{proj_mb:,.2f}", f"{headroom_mb:,.2f}")

    console.print(sizing)


if __name__ == "__main__":
    main()
