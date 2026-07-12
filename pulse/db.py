"""
Postgres access for Commerce Pulse.

Two roles:
  * metrics helpers  -> aggregate queries for the dashboard KPIs / charts
  * run_readonly_sql -> execute an AI-generated SELECT under strict guardrails
                        (read-only transaction, statement timeout, row cap)

Everything here is READ-ONLY. The dashboard never writes to the warehouse.
"""
from __future__ import annotations

import os
import re
import time
from contextlib import contextmanager

import psycopg2
from psycopg2.extras import RealDictCursor

PG = dict(
    host=os.getenv("POSTGRES_HOST", "postgres"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    user=os.getenv("POSTGRES_USER", "postgres"),
    password=os.getenv("POSTGRES_PASSWORD", "postgres"),
    dbname=os.getenv("POSTGRES_DB", "orders_db"),
)

# Cap rows the AI analyst can pull back, so a careless "select *" can't dump the
# whole table into the browser.
AI_ROW_CAP = int(os.getenv("AI_ROW_CAP", "500"))
AI_TIMEOUT_MS = int(os.getenv("AI_STATEMENT_TIMEOUT_MS", "4000"))


def wait_for_db(retries: int = 30, delay: float = 3.0) -> None:
    """Block until Postgres answers (it may still be booting)."""
    last = None
    for _ in range(retries):
        try:
            conn = psycopg2.connect(**PG)
            conn.close()
            return
        except psycopg2.OperationalError as e:  # not ready yet
            last = e
            time.sleep(delay)
    raise RuntimeError(f"Postgres never became available: {last}")


@contextmanager
def _cursor(readonly: bool = False):
    conn = psycopg2.connect(**PG)
    try:
        if readonly:
            conn.set_session(readonly=True)
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
        conn.commit()
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# Dashboard metrics
# --------------------------------------------------------------------------- #
def summary() -> dict:
    with _cursor() as cur:
        cur.execute(
            """
            SELECT
                (SELECT count(*) FROM orders)                              AS clean_orders,
                (SELECT coalesce(round(sum(amount), 2), 0) FROM orders)    AS revenue,
                (SELECT coalesce(round(avg(amount), 2), 0) FROM orders)    AS avg_order_value,
                (SELECT coalesce(round(avg(item_count), 2), 0) FROM orders) AS avg_basket,
                (SELECT count(*) FROM raw_order_events)                    AS raw_events,
                (SELECT count(*) FROM raw_order_events WHERE processed)    AS raw_processed
            """
        )
        return cur.fetchone()


def data_quality() -> dict:
    with _cursor() as cur:
        cur.execute(
            """
            SELECT
                coalesce(sum(raw_scanned), 0) AS scanned,
                coalesce(sum(loaded), 0)      AS loaded,
                coalesce(sum(dropped_bad), 0) AS dropped_bad,
                coalesce(sum(duplicates), 0)  AS duplicates
            FROM etl_run_log
            """
        )
        row = cur.fetchone()
    scanned = row["scanned"] or 0
    good = row["loaded"] or 0
    quality = round(100.0 * good / scanned, 1) if scanned else 0.0
    row["quality_pct"] = quality
    return row


def revenue_by_hour(hours: int = 24) -> list[dict]:
    with _cursor() as cur:
        cur.execute(
            """
            SELECT date_trunc('hour', order_ts) AS hour,
                   count(*)              AS orders,
                   round(sum(amount), 2) AS revenue
            FROM orders
            WHERE order_ts >= now() - (%s || ' hours')::interval
            GROUP BY 1 ORDER BY 1
            """,
            (hours,),
        )
        rows = cur.fetchall()
    for r in rows:
        r["hour"] = r["hour"].isoformat()
        r["revenue"] = float(r["revenue"] or 0)
    return rows


def top_products(limit: int = 8) -> list[dict]:
    with _cursor() as cur:
        cur.execute(
            """
            SELECT item ->> 'name' AS product,
                   sum((item ->> 'qty')::int) AS units,
                   round(sum((item ->> 'qty')::int * (item ->> 'price')::numeric), 2) AS gross
            FROM orders, jsonb_array_elements(items) AS item
            GROUP BY 1 ORDER BY units DESC NULLS LAST
            LIMIT %s
            """,
            (limit,),
        )
        rows = cur.fetchall()
    for r in rows:
        r["units"] = int(r["units"] or 0)
        r["gross"] = float(r["gross"] or 0)
    return rows


def top_customers(limit: int = 8) -> list[dict]:
    with _cursor() as cur:
        cur.execute(
            """
            SELECT user_id, max(user_name) AS name, count(*) AS orders,
                   round(sum(amount), 2) AS spend
            FROM orders GROUP BY user_id ORDER BY spend DESC LIMIT %s
            """,
            (limit,),
        )
        rows = cur.fetchall()
    for r in rows:
        r["spend"] = float(r["spend"] or 0)
    return rows


def etl_runs(limit: int = 15) -> list[dict]:
    with _cursor() as cur:
        cur.execute(
            """
            SELECT run_id, run_ts, raw_scanned, loaded, dropped_bad, duplicates
            FROM etl_run_log ORDER BY run_ts DESC LIMIT %s
            """,
            (limit,),
        )
        rows = cur.fetchall()
    for r in rows:
        r["run_ts"] = r["run_ts"].isoformat()
    return rows


# --------------------------------------------------------------------------- #
# Guarded execution for the AI analyst
# --------------------------------------------------------------------------- #
_FORBIDDEN = re.compile(
    r"\b(insert|update|delete|drop|alter|truncate|create|grant|revoke|"
    r"copy|call|do|merge|vacuum|reindex|comment|attach)\b",
    re.IGNORECASE,
)


class UnsafeQuery(Exception):
    pass


def sanitize_select(sql: str) -> str:
    """Allow exactly one read-only SELECT/CTE statement. Raise otherwise."""
    s = sql.strip().rstrip(";").strip()
    if not s:
        raise UnsafeQuery("empty query")
    if ";" in s:
        raise UnsafeQuery("multiple statements are not allowed")
    low = s.lower()
    if not (low.startswith("select") or low.startswith("with")):
        raise UnsafeQuery("only SELECT queries are allowed")
    if _FORBIDDEN.search(s):
        raise UnsafeQuery("query contains a forbidden keyword")
    return s


def run_readonly_sql(sql: str) -> dict:
    """Run an AI-generated SELECT safely and return columns + rows."""
    safe = sanitize_select(sql)
    conn = psycopg2.connect(**PG)
    try:
        conn.set_session(readonly=True, autocommit=False)
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(f"SET LOCAL statement_timeout = {AI_TIMEOUT_MS}")
            cur.execute(safe)
            rows = cur.fetchmany(AI_ROW_CAP)
            cols = [d[0] for d in cur.description] if cur.description else []
        conn.rollback()  # read-only; nothing to commit
    finally:
        conn.close()
    # Coerce non-JSON-native types (Decimal, datetime) to strings/floats.
    clean_rows = []
    for r in rows:
        clean = {}
        for k, v in r.items():
            if hasattr(v, "isoformat"):
                clean[k] = v.isoformat()
            elif isinstance(v, (int, float, str, bool)) or v is None:
                clean[k] = v
            else:
                clean[k] = float(v)
        clean_rows.append(clean)
    return {"columns": cols, "rows": clean_rows, "truncated": len(clean_rows) >= AI_ROW_CAP}
