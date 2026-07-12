"""
Live stream engine.

Runs a Kafka consumer in a background thread (kafka-python is blocking), scores
every event for fraud/anomalies, keeps a rolling in-memory picture of "right
now", and pushes each scored event to every connected browser over WebSockets.

The dashboard's live tape, ticking counters and per-second gauges are all driven
from here — no polling, events are pushed the instant they land.
"""
from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from collections import Counter, deque

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from fraud import FraudScorer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "order-events")
# Own consumer group + latest offset: Pulse watches the *live* stream and must
# not interfere with the landing consumer's committed offsets.
GROUP_ID = os.getenv("PULSE_GROUP", "pulse-live")


class Hub:
    """Fan-out of scored events to all connected WebSocket clients + live stats."""

    def __init__(self) -> None:
        self._clients: set = set()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._lock = threading.Lock()

        # rolling live state
        self.tape: deque[dict] = deque(maxlen=40)      # most recent events
        self.alerts: deque[dict] = deque(maxlen=30)    # most recent fraud flags
        self._event_times: deque[float] = deque(maxlen=500)  # for orders/sec
        self.totals = Counter()                        # ok/suspicious/fraud/...
        self.live_revenue = 0.0
        self.live_orders = 0
        self.product_units: Counter = Counter()
        self.started = time.time()

    # ---- lifecycle ---- #
    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    async def connect(self, ws) -> None:
        with self._lock:
            self._clients.add(ws)

    async def disconnect(self, ws) -> None:
        with self._lock:
            self._clients.discard(ws)

    # ---- broadcast (called from the consumer thread) ---- #
    def _broadcast(self, message: dict) -> None:
        if not self._loop:
            return
        data = json.dumps(message)
        with self._lock:
            clients = list(self._clients)
        for ws in clients:
            fut = asyncio.run_coroutine_threadsafe(self._safe_send(ws, data), self._loop)
            # don't block the consumer thread on slow clients
            fut.add_done_callback(lambda f: f.exception())

    async def _safe_send(self, ws, data: str) -> None:
        try:
            await ws.send_text(data)
        except Exception:
            await self.disconnect(ws)

    # ---- live metrics snapshot ---- #
    def orders_per_sec(self) -> float:
        now = time.monotonic()
        window = [t for t in self._event_times if now - t <= 5.0]
        return round(len(window) / 5.0, 2)

    def snapshot(self) -> dict:
        return {
            "type": "stats",
            "orders_per_sec": self.orders_per_sec(),
            "live_orders": self.live_orders,
            "live_revenue": round(self.live_revenue, 2),
            "totals": dict(self.totals),
            "uptime_sec": int(time.time() - self.started),
            "top_live": self.product_units.most_common(6),
            "alerts": list(self.alerts)[:8],
        }

    # ---- ingest one scored event ---- #
    def record(self, event: dict) -> None:
        self._event_times.append(time.monotonic())
        self.tape.appendleft(event)
        self.totals[event["level"]] += 1
        if event["level"] not in ("malformed", "duplicate"):
            self.live_orders += 1
            self.live_revenue += event.get("amount") or 0.0
            for name in event.get("product_names", []):
                self.product_units[name] += 1
        if event["level"] in ("fraud", "suspicious", "malformed"):
            self.alerts.appendleft(event)
        self._broadcast({"type": "event", **event})


hub = Hub()


def _connect_consumer() -> KafkaConsumer:
    while True:
        try:
            return KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP,
                group_id=GROUP_ID,
                auto_offset_reset="latest",
                enable_auto_commit=True,
                value_deserializer=lambda v: v.decode("utf-8"),
                consumer_timeout_ms=-1,
            )
        except NoBrokersAvailable:
            print("[pulse] Kafka not ready, retrying in 3s...", flush=True)
            time.sleep(3)


def _consume_loop() -> None:
    scorer = FraudScorer()
    consumer = _connect_consumer()
    print(f"[pulse] streaming {TOPIC} @ {BOOTSTRAP}", flush=True)
    for msg in consumer:
        try:
            payload = json.loads(msg.value)
        except (json.JSONDecodeError, TypeError):
            payload = {"_unparseable": True}

        verdict = scorer.score(payload)
        p = payload if isinstance(payload, dict) else {}
        items = p.get("items") if isinstance(p.get("items"), list) else []
        event = {
            "order_id": str(p.get("order_id", ""))[:8] or "—",
            "user_id": p.get("user_id"),
            "user_name": p.get("user_name"),
            "amount": _num(p.get("amount")),
            "item_count": len(items),
            "product_names": [it.get("name") for it in items if isinstance(it, dict)][:4],
            "level": verdict.level,
            "score": verdict.score,
            "reasons": verdict.reasons,
            "ts": time.time(),
        }
        hub.record(event)


def _num(v):
    try:
        return round(float(v), 2)
    except (TypeError, ValueError):
        return None


def start_stream() -> None:
    t = threading.Thread(target=_consume_loop, name="pulse-stream", daemon=True)
    t.start()
