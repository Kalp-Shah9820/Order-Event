"""
Real-time fraud / anomaly scoring.

Each order event coming off Kafka is scored the moment it arrives, before it is
even in the warehouse. Scoring is intentionally rule-based and stateful (a small
in-memory sliding window per user) rather than an ML model, because it needs to
be explainable — every flag carries a human-readable reason.

Signals:
  * VELOCITY   - one user firing many orders in a short window (bot / abuse).
  * HIGH_VALUE - order amount far above the running average (statistical outlier).
  * DUPLICATE  - the same order_id delivered more than once (replayed delivery).
  * MALFORMED  - the payload failed basic validation (bad/missing fields).

The result is a 0-100 risk score plus the list of reasons that fired.
"""
from __future__ import annotations

import time
from collections import defaultdict, deque
from dataclasses import dataclass, field

# --- tunables -------------------------------------------------------------- #
VELOCITY_WINDOW_SEC = 10.0     # look-back window per user
VELOCITY_LIMIT = 5             # orders within the window before it's suspicious
HIGH_VALUE_Z = 3.0             # std-devs above mean to flag an amount
HIGH_VALUE_MIN_SAMPLES = 30    # don't judge outliers until we've seen enough
HIGH_VALUE_ABS = 6000.0        # absolute rupee ceiling that's always suspicious

REQUIRED = ("order_id", "user_id", "amount", "timestamp", "items")


@dataclass
class Verdict:
    level: str                 # ok | duplicate | malformed | suspicious | fraud
    score: int                 # 0-100
    reasons: list[str] = field(default_factory=list)


class FraudScorer:
    def __init__(self) -> None:
        self._user_times: dict[int, deque[float]] = defaultdict(deque)
        self._seen_ids: set[str] = set()
        # Welford running stats for order amount (for the z-score outlier check).
        self._n = 0
        self._mean = 0.0
        self._m2 = 0.0

    # ---- running amount statistics (Welford) ---- #
    def _update_amount(self, amount: float) -> float:
        """Update running mean/variance, return z-score of this amount."""
        self._n += 1
        delta = amount - self._mean
        self._mean += delta / self._n
        self._m2 += delta * (amount - self._mean)
        if self._n < 2:
            return 0.0
        std = (self._m2 / (self._n - 1)) ** 0.5
        return (amount - self._mean) / std if std > 0 else 0.0

    def _is_valid(self, payload) -> bool:
        if not isinstance(payload, dict):
            return False
        if any(payload.get(k) in (None, "", []) for k in REQUIRED):
            return False
        try:
            if float(payload["amount"]) < 0:
                return False
        except (TypeError, ValueError):
            return False
        items = payload.get("items")
        return isinstance(items, list) and len(items) > 0

    def score(self, payload) -> Verdict:
        # 1. Malformed events never get further scoring — they're bad data, and
        #    the ETL will drop them. Flag and move on.
        if not self._is_valid(payload):
            return Verdict("malformed", 40, ["payload failed validation"])

        oid = str(payload["order_id"])
        user_id = int(payload["user_id"])
        amount = float(payload["amount"])
        reasons: list[str] = []
        score = 0

        # 2. Duplicate delivery of an order_id we've already seen live.
        duplicate = oid in self._seen_ids
        self._seen_ids.add(oid)
        if len(self._seen_ids) > 50000:  # bound memory
            self._seen_ids.pop()
        if duplicate:
            return Verdict("duplicate", 25, [f"order {oid[:8]} delivered again"])

        # 3. Velocity: how many orders from this user in the recent window?
        now = time.monotonic()
        dq = self._user_times[user_id]
        dq.append(now)
        while dq and now - dq[0] > VELOCITY_WINDOW_SEC:
            dq.popleft()
        if len(dq) >= VELOCITY_LIMIT:
            score += 55
            reasons.append(
                f"user {user_id} placed {len(dq)} orders in {int(VELOCITY_WINDOW_SEC)}s"
            )

        # 4. High-value outlier (relative z-score and/or absolute ceiling).
        z = self._update_amount(amount)
        if amount >= HIGH_VALUE_ABS:
            score += 45
            reasons.append(f"order value ₹{amount:,.0f} is very high")
        elif self._n >= HIGH_VALUE_MIN_SAMPLES and z >= HIGH_VALUE_Z:
            score += 35
            reasons.append(f"order value ₹{amount:,.0f} is {z:.1f}σ above average")

        score = min(score, 100)
        if score >= 60:
            level = "fraud"
        elif score >= 30:
            level = "suspicious"
        else:
            level = "ok"
        return Verdict(level, score, reasons)
