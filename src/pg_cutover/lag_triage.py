import psycopg
import requests
from rich.console import Console
from rich.table import Table

console = Console()
PG_DSN = "postgresql://postgres:pgpassword@127.0.0.1:15432/appdb"


def main():
    console.rule("[bold magenta]CDC & PostgreSQL Replication Lag Triage[/bold magenta]")

    # 1. Debezium Connector Task Health
    conn_tbl = Table(title="Debezium CDC Connector Status")
    conn_tbl.add_column("Connector", style="bold")
    conn_tbl.add_column("Connector State")
    conn_tbl.add_column("Worker Task State")
    try:
        resp = requests.get("http://127.0.0.1:18083/connectors/mysql-appdb-connector/status", timeout=3).json()
        c_state = resp["connector"]["state"]
        t_state = resp["tasks"][0]["state"] if resp.get("tasks") else "NONE"
        conn_tbl.add_row(resp["name"], f"[green]{c_state}[/green]", f"[green]{t_state}[/green]")
    except Exception as exc:
        conn_tbl.add_row("mysql-appdb-connector", f"[red]ERROR: {exc}[/red]", "-")
    console.print(conn_tbl)

    # 2. PostgreSQL WAL, Replication Slots & Active Wait Events
    with psycopg.connect(PG_DSN) as conn:
        cur_lsn = conn.execute("SELECT pg_current_wal_lsn();").fetchone()[0]
        console.print(f"[bold]Current PostgreSQL WAL LSN:[/bold] {cur_lsn}")

        slots = conn.execute(
            """
            SELECT slot_name, slot_type, active,
                   pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
            FROM pg_replication_slots;
            """
        ).fetchall()

        slot_tbl = Table(title="PostgreSQL Replication Slots (Orphaned Slot Guard)")
        slot_tbl.add_column("Slot Name")
        slot_tbl.add_column("Type")
        slot_tbl.add_column("Active")
        slot_tbl.add_column("Retained WAL", justify="right")
        if slots:
            for s in slots:
                slot_tbl.add_row(s[0], s[1], str(s[2]), s[3] or "0 bytes")
        else:
            slot_tbl.add_row("(none)", "-", "-", "0 bytes")
        console.print(slot_tbl)

        waits = conn.execute(
            """
            SELECT pid, usename, application_name, state,
                   COALESCE(wait_event_type, 'CPU/Running') AS wait_type,
                   COALESCE(wait_event, 'None') AS wait_event
            FROM pg_stat_activity
            WHERE datname = 'appdb' AND pid <> pg_backend_pid();
            """
        ).fetchall()

        wait_tbl = Table(title="Active Sessions & Wait-Event Profile")
        wait_tbl.add_column("PID", justify="right")
        wait_tbl.add_column("App")
        wait_tbl.add_column("State")
        wait_tbl.add_column("Wait Type")
        wait_tbl.add_column("Wait Event")
        for w in waits:
            wait_tbl.add_row(str(w[0]), w[1] or "-", w[2] or "-", w[3] or "-", w[4])
        console.print(wait_tbl)


if __name__ == "__main__":
    main()
