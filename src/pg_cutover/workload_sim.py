import random
import time
import click
import pymysql
from rich.console import Console

console = Console()

MYSQL_CFG = {
    "host": "127.0.0.1",
    "port": 13306,
    "user": "root",
    "password": "rootpassword",
    "database": "appdb",
    "autocommit": True,
}


@click.command()
@click.option("--rate", default=20, show_default=True, help="Target write transactions per second.")
@click.option("--duration", default=30, show_default=True, help="Seconds to run before stopping.")
def main(rate: int, duration: int):
    console.print(f"[cyan]Starting live OLTP workload against MySQL (~{rate} writes/sec for {duration}s)...[/cyan]")
    conn = pymysql.connect(**MYSQL_CFG)
    interval = 1.0 / max(1, rate)
    t_end = time.perf_counter() + duration
    inserts = 0
    updates = 0

    try:
        with conn.cursor() as cur:
            while time.perf_counter() < t_end:
                t0 = time.perf_counter()
                cust_id = random.randint(1, 10000)

                if random.random() < 0.75:
                    total = round(random.uniform(15.0, 750.0), 2)
                    status = random.choice(["pending", "paid", "shipped"])
                    cur.execute(
                        "INSERT INTO orders (customer_id, order_total, status) VALUES (%s, %s, %s)",
                        (cust_id, total, status),
                    )
                    inserts += 1
                else:
                    new_tier = random.choice(["free", "pro", "enterprise"])
                    cur.execute(
                        "UPDATE customers SET tier = %s WHERE customer_id = %s",
                        (new_tier, cust_id),
                    )
                    updates += 1

                sleep_for = interval - (time.perf_counter() - t0)
                if sleep_for > 0:
                    time.sleep(sleep_for)
    except pymysql.err.OperationalError as exc:
        console.print(f"[yellow]Workload paused/halted by database lock or read-only mode: {exc}[/yellow]")
    finally:
        conn.close()
        console.print(f"[green]Workload complete:[/green] {inserts:,} order inserts, {updates:,} customer updates.")


if __name__ == "__main__":
    main()
