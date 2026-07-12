"""
Order-event producer.

Generates a stream of fake e-commerce orders with Faker and publishes them as
JSON to a Kafka topic. To make the downstream cleaning step meaningful, a
configurable fraction of events are intentionally *malformed* (missing/garbage
fields) or *duplicated* (a previously-sent order_id re-emitted).

Kafka is a buffer: this producer does not know or care whether anything is
consuming the topic. It just keeps publishing.
"""
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

fake = Faker()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "order-events")
EPS = float(os.getenv("EVENTS_PER_SECOND", "5"))
MALFORMED_RATE = float(os.getenv("MALFORMED_RATE", "0.10"))
DUPLICATE_RATE = float(os.getenv("DUPLICATE_RATE", "0.10"))

CATALOG = [
    ("SKU-1001", "Matte Lipstick"),
    ("SKU-1002", "Kajal Pencil"),
    ("SKU-1003", "Face Serum"),
    ("SKU-1004", "Sunscreen SPF50"),
    ("SKU-1005", "Compact Powder"),
    ("SKU-1006", "Nail Polish"),
    ("SKU-1007", "Hair Oil"),
    ("SKU-1008", "Perfume 50ml"),
]


def connect_producer():
    """Kafka takes a while to come up; retry until a broker answers."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=5,
                linger_ms=50,
            )
            print(f"[producer] connected to Kafka at {BOOTSTRAP}", flush=True)
            return producer
        except NoBrokersAvailable:
            print("[producer] Kafka not ready, retrying in 3s...", flush=True)
            time.sleep(3)


def build_order():
    """A well-formed order event."""
    n_items = random.randint(1, 4)
    items = []
    for _ in range(n_items):
        sku, name = random.choice(CATALOG)
        items.append(
            {
                "sku": sku,
                "name": name,
                "qty": random.randint(1, 3),
                "price": round(random.uniform(99, 1499), 2),
            }
        )
    amount = round(sum(i["qty"] * i["price"] for i in items), 2)
    return {
        "order_id": str(uuid.uuid4()),
        "user_id": random.randint(1000, 9999),
        "user_name": fake.name(),
        "items": items,
        "amount": amount,
        "currency": "INR",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def corrupt(order):
    """Return a malformed variant of an order to exercise the cleaning step."""
    mode = random.choice(
        ["drop_amount", "bad_amount", "drop_order_id", "bad_timestamp", "empty_items"]
    )
    bad = dict(order)
    if mode == "drop_amount":
        bad.pop("amount", None)
    elif mode == "bad_amount":
        bad["amount"] = random.choice(["N/A", "", None, "free"])
    elif mode == "drop_order_id":
        bad.pop("order_id", None)
    elif mode == "bad_timestamp":
        bad["timestamp"] = random.choice(["not-a-date", "", None])
    elif mode == "empty_items":
        bad["items"] = []
        bad["amount"] = 0
    bad["_defect"] = mode  # tag so you can see it in the raw table
    return bad


def main():
    producer = connect_producer()
    recent_ids = []  # pool of previously sent order_ids for duplicate injection
    sent = 0
    interval = 1.0 / EPS if EPS > 0 else 0.2

    while True:
        r = random.random()
        if recent_ids and r < DUPLICATE_RATE:
            # Re-emit a prior order verbatim (a real duplicate delivery).
            order = dict(random.choice(recent_ids))
            kind = "duplicate"
        elif r < DUPLICATE_RATE + MALFORMED_RATE:
            order = corrupt(build_order())
            kind = "malformed"
        else:
            order = build_order()
            recent_ids.append(order)
            recent_ids = recent_ids[-200:]  # bound memory
            kind = "clean"

        key = order.get("order_id")
        producer.send(TOPIC, key=key, value=order)
        sent += 1
        if sent % 20 == 0:
            producer.flush()
            print(f"[producer] sent={sent} last={kind} topic={TOPIC}", flush=True)

        time.sleep(interval)


if __name__ == "__main__":
    main()
