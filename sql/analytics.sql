-- Example analytics against the clean `orders` table.
-- Connect:  docker compose exec postgres psql -U postgres -d orders_db
-- Then run any of these.

-- 1. Pipeline health: how many raw events landed, how many are cleaned/loaded.
SELECT
    (SELECT count(*) FROM raw_order_events)                       AS raw_events,
    (SELECT count(*) FROM raw_order_events WHERE processed)       AS raw_processed,
    (SELECT count(*) FROM orders)                                 AS clean_orders;

-- 2. What every ETL run did (the audit trail Airflow writes each run).
SELECT run_id, run_ts, raw_scanned, loaded, dropped_bad, duplicates
FROM etl_run_log
ORDER BY run_ts DESC
LIMIT 20;

-- 3. Revenue by hour.
SELECT
    date_trunc('hour', order_ts) AS hour,
    count(*)                     AS orders,
    round(sum(amount), 2)        AS revenue
FROM orders
GROUP BY 1
ORDER BY 1 DESC;

-- 4. Top 10 customers by spend.
SELECT
    user_id,
    max(user_name)          AS name,
    count(*)                AS orders,
    round(sum(amount), 2)   AS total_spend,
    round(avg(amount), 2)   AS avg_order_value
FROM orders
GROUP BY user_id
ORDER BY total_spend DESC
LIMIT 10;

-- 5. Best-selling products (unnest the items JSON array).
SELECT
    item ->> 'sku'                          AS sku,
    item ->> 'name'                         AS product,
    sum((item ->> 'qty')::int)              AS units_sold,
    round(sum((item ->> 'qty')::int * (item ->> 'price')::numeric), 2) AS gross
FROM orders, jsonb_array_elements(items) AS item
GROUP BY 1, 2
ORDER BY units_sold DESC
LIMIT 10;

-- 6. Average order value and basket size overall.
SELECT
    count(*)                    AS orders,
    round(avg(amount), 2)       AS avg_order_value,
    round(avg(item_count), 2)   AS avg_items_per_order
FROM orders;

-- 7. Proof that de-duplication worked: order_id is unique in the clean table.
SELECT order_id, count(*)
FROM orders
GROUP BY order_id
HAVING count(*) > 1;   -- expect zero rows
