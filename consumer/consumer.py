"""
Kafka -> Postgres landing consumer.

This is the "drain the buffer" step. It reads every message off the topic and
writes it, untouched, into a raw landing table (raw_order_events). It performs
NO cleaning or validation on purpose: the raw table is an append-only record of
exactly what arrived, including malformed and duplicate events. Airflow does the
cleaning downstream.

Because it stores the raw JSON plus Kafka offset/partition, the pipeline stays
replayable and the two roles (ingest vs. transform) stay decoupled.
"""
import json
import os
import time

import psycopg2
from psycopg2.extras import Json
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "order-events")
GROUP_ID = os.getenv("CONSUMER_GROUP", "landing-loader")

PG = dict(
    host=os.getenv("POSTGRES_HOST", "postgres"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    user=os.getenv("POSTGRES_USER", "postgres"),
    password=os.getenv("POSTGRES_PASSWORD", "postgres"),
    dbname=os.getenv("POSTGRES_DB", "orders_db"),
)

INSERT_SQL = """
    INSERT INTO raw_order_events
        (kafka_topic, kafka_partition, kafka_offset, message_key, raw_payload)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (kafka_topic, kafka_partition, kafka_offset) DO NOTHING
"""


def connect_pg():
    while True:
        try:
            conn = psycopg2.connect(**PG)
            conn.autocommit = False
            print("[consumer] connected to Postgres", flush=True)
            return conn
        except psycopg2.OperationalError as e:
            print(f"[consumer] Postgres not ready ({e}); retrying in 3s...", flush=True)
            time.sleep(3)


def connect_consumer():
    while True:
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP,
                group_id=GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda v: v.decode("utf-8"),
                key_deserializer=lambda k: k.decode("utf-8") if k else None,
                consumer_timeout_ms=-1,
            )
            print(f"[consumer] subscribed to {TOPIC} at {BOOTSTRAP}", flush=True)
            return consumer
        except NoBrokersAvailable:
            print("[consumer] Kafka not ready, retrying in 3s...", flush=True)
            time.sleep(3)


def main():
    conn = connect_pg()
    consumer = connect_consumer()
    count = 0

    for msg in consumer:
        # Store raw text as JSON where possible; keep the string if it isn't
        # valid JSON so nothing is ever silently dropped at the ingest layer.
        try:
            payload = json.loads(msg.value)
        except (json.JSONDecodeError, TypeError):
            payload = {"_unparseable": msg.value}

        try:
            with conn.cursor() as cur:
                cur.execute(
                    INSERT_SQL,
                    (
                        msg.topic,
                        msg.partition,
                        msg.offset,
                        msg.key,
                        Json(payload),
                    ),
                )
            conn.commit()
            consumer.commit()  # advance offset only after the row is durable
            count += 1
            if count % 20 == 0:
                print(f"[consumer] landed={count} last_offset={msg.offset}", flush=True)
        except psycopg2.Error as e:
            conn.rollback()
            print(f"[consumer] insert failed ({e}); reconnecting...", flush=True)
            conn = connect_pg()


if __name__ == "__main__":
    main()
