"""
order_events_etl
================
Scheduled batch ETL that turns raw Kafka-landed events into clean orders.

Flow per run:
    extract  -> count unprocessed rows in raw_order_events
    transform_load -> validate (drop malformed), de-duplicate order_ids,
                      upsert the survivors into `orders`, mark raw rows processed
    report   -> write a row to etl_run_log and log a summary

Why this shape maps to real data engineering:
  * Airflow gives scheduling + a visual dashboard of which runs passed/failed.
  * `retries` makes a transient failure self-healing (the run just tries again).
  * The whole thing is idempotent: ON CONFLICT DO NOTHING on the orders PK plus
    "only mark raw rows processed inside the same successful transaction" means a
    retried or replayed run can never double-load or lose data.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta

import pendulum
import psycopg2
from psycopg2.extras import execute_values

from airflow.decorators import dag, task

PG = dict(
    host=os.getenv("POSTGRES_HOST", "postgres"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    user=os.getenv("POSTGRES_USER", "postgres"),
    password=os.getenv("POSTGRES_PASSWORD", "postgres"),
    dbname=os.getenv("POSTGRES_DB", "orders_db"),
)

# Cap how many raw rows one run pulls, so a big backlog is drained over several
# runs instead of one giant transaction.
BATCH_LIMIT = int(os.getenv("ETL_BATCH_LIMIT", "5000"))

REQUIRED = ("order_id", "user_id", "amount", "timestamp", "items")

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


def _pg():
    conn = psycopg2.connect(**PG)
    conn.autocommit = False
    return conn


def _valid(payload: dict):
    """Return a normalised order dict if the payload is valid, else None."""
    if not isinstance(payload, dict):
        return None
    if any(payload.get(k) in (None, "", []) for k in REQUIRED):
        return None
    # amount must be a real, non-negative number
    try:
        amount = float(payload["amount"])
    except (TypeError, ValueError):
        return None
    if amount < 0:
        return None
    # timestamp must parse
    try:
        ts = pendulum.parse(str(payload["timestamp"]))
    except Exception:
        return None
    items = payload["items"]
    if not isinstance(items, list) or len(items) == 0:
        return None
    order_id = str(payload["order_id"])
    try:
        user_id = int(payload["user_id"])
    except (TypeError, ValueError):
        return None
    return {
        "order_id": order_id,
        "user_id": user_id,
        "user_name": payload.get("user_name"),
        "items": json.dumps(items),
        "item_count": len(items),
        "amount": round(amount, 2),
        "currency": payload.get("currency", "INR"),
        "order_ts": ts.isoformat(),
    }


@dag(
    dag_id="order_events_etl",
    description="Clean, de-duplicate and load Kafka order events into Postgres",
    schedule="@hourly",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    default_args=default_args,
    tags=["kafka", "etl", "orders"],
)
def order_events_etl():

    @task
    def extract() -> int:
        """How many raw rows are waiting? Skip the heavy work if none."""
        with _pg() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM raw_order_events WHERE processed = FALSE"
            )
            pending = cur.fetchone()[0]
        print(f"[extract] {pending} unprocessed raw events")
        return pending

    @task
    def transform_load(pending: int) -> dict:
        """Validate, de-duplicate, upsert, and mark raw rows processed."""
        stats = {"raw_scanned": 0, "loaded": 0, "dropped_bad": 0, "duplicates": 0}
        if pending == 0:
            return stats

        conn = _pg()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, raw_payload
                    FROM raw_order_events
                    WHERE processed = FALSE
                    ORDER BY id
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                    """,
                    (BATCH_LIMIT,),
                )
                rows = cur.fetchall()
                stats["raw_scanned"] = len(rows)

                raw_ids = [r[0] for r in rows]

                # Validate + de-dupe within the batch, keeping the latest ts per
                # order_id (a duplicate delivery collapses to one row).
                best: dict[str, dict] = {}
                for _id, payload in rows:
                    clean = _valid(payload)
                    if clean is None:
                        stats["dropped_bad"] += 1
                        continue
                    oid = clean["order_id"]
                    if oid in best:
                        stats["duplicates"] += 1
                        if clean["order_ts"] > best[oid]["order_ts"]:
                            best[oid] = clean
                    else:
                        best[oid] = clean

                if best:
                    values = [
                        (
                            c["order_id"],
                            c["user_id"],
                            c["user_name"],
                            c["items"],
                            c["item_count"],
                            c["amount"],
                            c["currency"],
                            c["order_ts"],
                        )
                        for c in best.values()
                    ]
                    # ON CONFLICT DO NOTHING also collapses cross-batch dupes
                    # (an order_id already loaded by an earlier run).
                    # RETURNING + fetch=True gives the rows actually inserted,
                    # across all execute_values pages. cur.rowcount can't be used
                    # here: it only reflects the LAST page (default 100 rows), so
                    # it silently undercounts any run that loads >100 orders.
                    inserted = execute_values(
                        cur,
                        """
                        INSERT INTO orders
                            (order_id, user_id, user_name, items, item_count,
                             amount, currency, order_ts)
                        VALUES %s
                        ON CONFLICT (order_id) DO NOTHING
                        RETURNING order_id
                        """,
                        values,
                        fetch=True,
                    )
                    stats["loaded"] = len(inserted)

                # Mark every scanned raw row processed — including the bad ones,
                # so they are not re-scanned forever. This happens in the SAME
                # transaction as the insert: if anything fails, both roll back.
                if raw_ids:
                    execute_values(
                        cur,
                        "UPDATE raw_order_events SET processed = TRUE "
                        "WHERE id IN (SELECT id FROM (VALUES %s) AS t(id))",
                        [(i,) for i in raw_ids],
                    )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        print(f"[transform_load] {stats}")
        return stats

    @task
    def report(stats: dict) -> None:
        """Persist a run-log row and print a human summary."""
        with _pg() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO etl_run_log
                    (raw_scanned, loaded, dropped_bad, duplicates)
                VALUES (%(raw_scanned)s, %(loaded)s, %(dropped_bad)s, %(duplicates)s)
                """,
                stats,
            )
            conn.commit()
        print(
            "[report] scanned={raw_scanned} loaded={loaded} "
            "dropped_bad={dropped_bad} duplicates={duplicates}".format(**stats)
        )

    pending = extract()
    stats = transform_load(pending)
    report(stats)


order_events_etl()
