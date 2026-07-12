"""
Attack simulator — for demos.

Publishes a burst of orders from a SINGLE user in a very short window, straight
into the real Kafka topic. Because it flows through the genuine pipeline, the
live fraud scorer trips for real:
  * the high order amounts fire the HIGH_VALUE rule (score+45 each), and
  * the 5th+ order within the velocity window fires the VELOCITY rule (score+55),
    pushing those events to level "fraud" — red alerts on the dashboard.

These are structurally valid orders, so (like any order) they'll also be landed
and loaded by the normal pipeline. They're tagged with an obvious attacker name
so they're easy to spot / clean up.
"""
from __future__ import annotations

import json
import os
import random
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "order-events")

_CATALOG = [("SKU-1008", "Perfume 50ml"), ("SKU-1003", "Face Serum"), ("SKU-1004", "Sunscreen SPF50")]
_producer: KafkaProducer | None = None


def _get_producer() -> KafkaProducer:
    global _producer
    if _producer is None:
        _producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retries=3,
        )
    return _producer


def simulate_fraud(count: int = 7) -> dict:
    """Fire `count` high-value orders from one user in a burst."""
    producer = _get_producer()
    uid = random.randint(1000, 9999)
    for _ in range(count):
        sku, name = random.choice(_CATALOG)
        amount = round(random.uniform(7000, 16000), 2)  # trips HIGH_VALUE (>= ₹6000)
        order = {
            "order_id": str(uuid.uuid4()),
            "user_id": uid,
            "user_name": f"⚠ Attacker #{uid}",
            "items": [{"sku": sku, "name": name, "qty": 1, "price": amount}],
            "amount": amount,
            "currency": "INR",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        producer.send(TOPIC, key=order["order_id"], value=order)
    producer.flush()
    return {"user_id": uid, "orders_sent": count}
