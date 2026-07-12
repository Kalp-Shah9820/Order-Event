-- Runs once, on first init of the Postgres data container.
-- Creates (1) a separate metadata database for Airflow and (2) the data model
-- for the order pipeline inside orders_db.

-- ---------------------------------------------------------------------------
-- 1. Airflow needs its own database for its metadata (DAG runs, task state).
--    Keeping it in the same Postgres instance means one fewer container.
-- ---------------------------------------------------------------------------
CREATE DATABASE airflow;

-- ---------------------------------------------------------------------------
-- 2. Data model (this script already runs inside POSTGRES_DB = orders_db).
-- ---------------------------------------------------------------------------

-- Raw landing table: exactly what the consumer pulled off Kafka, untouched.
-- Append-only. Malformed and duplicate events live here too.
CREATE TABLE IF NOT EXISTS raw_order_events (
    id              BIGSERIAL PRIMARY KEY,
    kafka_topic     TEXT        NOT NULL,
    kafka_partition INT         NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    message_key     TEXT,
    raw_payload     JSONB       NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed       BOOLEAN     NOT NULL DEFAULT FALSE,
    -- One offset in one partition of one topic is a single message: makes the
    -- consumer's insert idempotent so a replay can't create duplicate rows.
    CONSTRAINT uq_kafka_coord UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS ix_raw_unprocessed
    ON raw_order_events (processed)
    WHERE processed = FALSE;

-- Clean table: one row per valid, de-duplicated order. This is what analysts
-- and the app read from.
CREATE TABLE IF NOT EXISTS orders (
    order_id    UUID        PRIMARY KEY,
    user_id     INT         NOT NULL,
    user_name   TEXT,
    items       JSONB       NOT NULL,
    item_count  INT         NOT NULL,
    amount      NUMERIC(12,2) NOT NULL CHECK (amount >= 0),
    currency    TEXT        NOT NULL DEFAULT 'INR',
    order_ts    TIMESTAMPTZ NOT NULL,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_orders_ts   ON orders (order_ts);
CREATE INDEX IF NOT EXISTS ix_orders_user ON orders (user_id);

-- Small audit table so each Airflow run leaves a trail of what it did.
CREATE TABLE IF NOT EXISTS etl_run_log (
    run_id       BIGSERIAL PRIMARY KEY,
    run_ts       TIMESTAMPTZ NOT NULL DEFAULT now(),
    raw_scanned  INT NOT NULL,
    loaded       INT NOT NULL,
    dropped_bad  INT NOT NULL,
    duplicates   INT NOT NULL
);
