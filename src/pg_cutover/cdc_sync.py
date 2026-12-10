from datetime import datetime, timezone
import json
import time
import click
from kafka import KafkaConsumer
import psycopg
import pymysql
from rich.console import Console

console = Console()

PG_DSN = "postgresql://postgres:pgpassword@127.0.0.1:15432/appdb"
MYSQL_CFG = {
    "host": "127.0.0.1",
    "port": 13306,
    "user": "root",
    "password": "rootpassword",
    "database": "appdb",
}


def micros_to_utc(val):
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return datetime.fromtimestamp(val / 1_000_000, tz=timezone.utc)
    return val


def apply_event(cur, topic: str, payload: dict):
    op = payload.get("op")
    if op not in ("c", "u", "r", "d"):
        return

    if topic.endswith(".customers"):
        if op == "d":
            before = payload["before"]
            cur.execute("DELETE FROM customers WHERE customer_id = %s", (before["customer_id"],))
        else:
            after = payload["after"]
            cur.execute(
                """
                INSERT INTO customers (customer_id, email, full_name, tier, created_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (customer_id) DO UPDATE SET
                    email = EXCLUDED.email,
                    full_name = EXCLUDED.full_name,
                    tier = EXCLUDED.tier,
                    created_at = EXCLUDED.created_at,
                    updated_at = EXCLUDED.updated_at;
                """,
                (
                    after["customer_id"],
                    after["email"],
                    after["full_name"],
                    after["tier"],
                    micros_to_utc(after["created_at"]),
                    micros_to_utc(after["updated_at"]),
                ),
            )

    elif topic.endswith(".orders"):
        if op == "d":
            before = payload["before"]
            cur.execute("DELETE FROM orders WHERE order_id = %s", (before["order_id"],))
        else:
            after = payload["after"]
            cur.execute(
                """
                INSERT INTO orders (order_id, customer_id, order_total, status, created_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (order_id) DO UPDATE SET
                    customer_id = EXCLUDED.customer_id,
                    order_total = EXCLUDED.order_total,
                    status = EXCLUDED.status,
                    created_at = EXCLUDED.created_at,
                    updated_at = EXCLUDED.updated_at;
                """,
                (
                    after["order_id"],
                    after["customer_id"],
                    after["order_total"],
                    after["status"],
                    micros_to_utc(after["created_at"]),
                    micros_to_utc(after["updated_at"]),
                ),
            )


def drain_cdc_queue(consumer: KafkaConsumer, pg_conn: psycopg.Connection, idle_timeout_ms: int = 1500) -> int:
    applied = 0
    with pg_conn.cursor() as cur:
        while True:
            records = consumer.poll(timeout_ms=idle_timeout_ms, max_records=500)
            if not records:
                break
            for tp, messages in records.items():
                for msg in messages:
                    if msg.value is None:
                        continue
                    payload = msg.value.get("payload", msg.value)
                    apply_event(cur, tp.topic, payload)
                    applied += 1
            pg_conn.commit()
            consumer.commit()
    return applied


@click.command()
@click.option("--freeze-cutover", is_flag=True, help="Quiesce MySQL writes, drain final CDC events, and sync sequences.")
def main(freeze_cutover: bool):
    consumer = KafkaConsumer(
        "dbserver1.appdb.customers",
        "dbserver1.appdb.orders",
        bootstrap_servers=["127.0.0.1:19092"],
        group_id="pg-cutover-applier",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else None,
    )
    pg_conn = psycopg.connect(PG_DSN)

    try:
        if not freeze_cutover:
            console.rule("[bold cyan]CDC Catch-Up Replay[/bold cyan]")
            count = drain_cdc_queue(consumer, pg_conn)
            console.print(f"[green]Applied {count:,} CDC events to PostgreSQL.[/green]")
            return

        console.rule("[bold red]Executing Zero-Downtime Cutover Drain[/bold red]")
        t0 = time.perf_counter()

        # 1. Catch up existing backlog before quiescing source writes
        pre_count = drain_cdc_queue(consumer, pg_conn, idle_timeout_ms=1000)
        console.print(f"Pre-freeze catch-up applied: {pre_count:,} events")

        # 2. Quiesce source MySQL writes briefly
        mysql_conn = pymysql.connect(**MYSQL_CFG)
        try:
            with mysql_conn.cursor() as mcur:
                mcur.execute("SET GLOBAL read_only = ON;")
            console.print("[yellow]MySQL set to READ_ONLY — draining remaining tail events...[/yellow]")

            # 3. Drain final tail events from Redpanda
            tail_count = drain_cdc_queue(consumer, pg_conn, idle_timeout_ms=2000)

            # 4. Fast-forward PostgreSQL IDENTITY sequences to new MAX(pk)
            with pg_conn.cursor() as pcur:
                c_seq = pcur.execute("SELECT setval(pg_get_serial_sequence('customers', 'customer_id'), MAX(customer_id), true) FROM customers;").fetchone()[0]
                o_seq = pcur.execute("SELECT setval(pg_get_serial_sequence('orders', 'order_id'), MAX(order_id), true) FROM orders;").fetchone()[0]
            pg_conn.commit()

            downtime_ms = (time.perf_counter() - t0) * 1000
            console.print(f"[bold green]Cutover complete![/bold green] Tail events drained: {tail_count:,} | Freeze window: {downtime_ms:.0f} ms")
            console.print(f"Synced sequences -> customers: {c_seq:,}, orders: {o_seq:,}")
        finally:
            with mysql_conn.cursor() as mcur:
                mcur.execute("SET GLOBAL read_only = OFF;")
            mysql_conn.close()
    finally:
        consumer.close()
        pg_conn.close()


if __name__ == "__main__":
    main()
