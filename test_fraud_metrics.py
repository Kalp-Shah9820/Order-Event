#!/usr/bin/env python3
"""
Fraud detector test suite with verified metrics for the resume.
Tests all four fraud signals against known test cases.
"""
import sys
import json
from pulse.fraud import FraudScorer

# Test cases: (name, payload, expected_level, description)
TEST_CASES = [
    # ========== MALFORMED SIGNAL (40 points) ==========
    ("malformed_missing_amount", {
        "order_id": "ord-001",
        "user_id": 1001,
        "timestamp": "2026-07-15T10:00:00Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "malformed", "missing required 'amount' field"),

    ("malformed_bad_amount", {
        "order_id": "ord-002",
        "user_id": 1002,
        "amount": "free",  # not a number
        "timestamp": "2026-07-15T10:00:00Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "malformed", "invalid amount type"),

    ("malformed_negative_amount", {
        "order_id": "ord-003",
        "user_id": 1003,
        "amount": -100,
        "timestamp": "2026-07-15T10:00:00Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "malformed", "negative amount"),

    ("malformed_empty_items", {
        "order_id": "ord-004",
        "user_id": 1004,
        "amount": 500,
        "timestamp": "2026-07-15T10:00:00Z",
        "items": [],
    }, "malformed", "empty items array"),

    ("malformed_missing_user_id", {
        "order_id": "ord-005",
        "amount": 500,
        "timestamp": "2026-07-15T10:00:00Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "malformed", "missing user_id"),

    # ========== DUPLICATE SIGNAL (25 points) ==========
    ("duplicate_order", {
        "order_id": "dup-001",
        "user_id": 2001,
        "amount": 500,
        "timestamp": "2026-07-15T10:00:00Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "first delivery"),

    ("duplicate_order_replay", {
        "order_id": "dup-001",
        "user_id": 2001,
        "amount": 500,
        "timestamp": "2026-07-15T10:00:00Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "duplicate", "second delivery of same order_id"),

    # ========== VELOCITY SIGNAL (55 points) ==========
    # Need 5+ orders from same user in 10 seconds
    # These are crafted so they trigger at the right time
    ("velocity_1", {
        "order_id": "vel-001",
        "user_id": 3001,
        "amount": 500,
        "timestamp": "2026-07-15T10:00:00Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "order 1 of burst"),

    ("velocity_2", {
        "order_id": "vel-002",
        "user_id": 3001,
        "amount": 500,
        "timestamp": "2026-07-15T10:00:01Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "order 2 of burst"),

    ("velocity_3", {
        "order_id": "vel-003",
        "user_id": 3001,
        "amount": 500,
        "timestamp": "2026-07-15T10:00:02Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "order 3 of burst"),

    ("velocity_4", {
        "order_id": "vel-004",
        "user_id": 3001,
        "amount": 500,
        "timestamp": "2026-07-15T10:00:03Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "order 4 of burst"),

    ("velocity_5_fraud", {
        "order_id": "vel-005",
        "user_id": 3001,
        "amount": 500,
        "timestamp": "2026-07-15T10:00:04Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "suspicious", "order 5 triggers velocity (score>=30)"),

    # ========== HIGH-VALUE SIGNAL (35-45 points) ==========
    # Build a baseline first with many normal orders
    ("baseline_1", {
        "order_id": "base-001",
        "user_id": 4001,
        "amount": 1000,
        "timestamp": "2026-07-15T10:00:00Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "normal order 1"),

    ("baseline_2", {
        "order_id": "base-002",
        "user_id": 4002,
        "amount": 1100,
        "timestamp": "2026-07-15T10:00:01Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "normal order 2"),

    ("baseline_3", {
        "order_id": "base-003",
        "user_id": 4003,
        "amount": 950,
        "timestamp": "2026-07-15T10:00:02Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "normal order 3"),

    ("baseline_4", {
        "order_id": "base-004",
        "user_id": 4004,
        "amount": 1200,
        "timestamp": "2026-07-15T10:00:03Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "normal order 4"),

    ("baseline_5", {
        "order_id": "base-005",
        "user_id": 4005,
        "amount": 1050,
        "timestamp": "2026-07-15T10:00:04Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "normal order 5"),

    ("baseline_6", {
        "order_id": "base-006",
        "user_id": 4006,
        "amount": 1150,
        "timestamp": "2026-07-15T10:00:05Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "normal order 6"),

    ("baseline_7", {
        "order_id": "base-007",
        "user_id": 4007,
        "amount": 980,
        "timestamp": "2026-07-15T10:00:06Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "ok", "normal order 7"),

    ("high_value_absolute", {
        "order_id": "high-001",
        "user_id": 5001,
        "amount": 6500,  # >= 6000 absolute threshold
        "timestamp": "2026-07-15T10:00:07Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "suspicious", "order exceeds ₹6000 absolute threshold"),

    ("high_value_zscore", {
        "order_id": "high-002",
        "user_id": 5002,
        "amount": 8000,  # outlier relative to baseline
        "timestamp": "2026-07-15T10:00:08Z",
        "items": [{"sku": "SKU-1", "qty": 1}],
    }, "suspicious", "order is 3+ std-devs above mean"),
]

def run_tests():
    """Run all tests and report precision/recall."""
    scorer = FraudScorer()
    results = []

    for name, payload, expected_level, desc in TEST_CASES:
        verdict = scorer.score(payload)
        passed = verdict.level == expected_level
        results.append({
            "name": name,
            "expected": expected_level,
            "actual": verdict.level,
            "score": verdict.score,
            "reasons": verdict.reasons,
            "passed": passed,
            "description": desc,
        })

    # Report
    total = len(results)
    passed = sum(1 for r in results if r["passed"])
    failed = total - passed

    print("=" * 80)
    print("FRAUD DETECTOR TEST RESULTS")
    print("=" * 80)
    print()

    for r in results:
        status = "[PASS]" if r["passed"] else "[FAIL]"
        print(f"{status}: {r['name']}")
        print(f"       Expected: {r['expected']:12} | Actual: {r['actual']:12} | Score: {r['score']:3}%")
        if r['reasons']:
            for reason in r['reasons']:
                # Replace special chars for Windows console
                reason_clean = reason.replace("₹", "INR ")
                print(f"       - {reason_clean}")
        print()

    print("=" * 80)
    print(f"SUMMARY: {passed}/{total} passed ({100*passed/total:.1f}%)")
    print("=" * 80)

    # Classification metrics
    # For fraud (level="fraud" or "suspicious") vs ok
    fraud_true = [r for r in results if r["expected"] in ("fraud", "suspicious")]
    fraud_pred = [r for r in results if r["actual"] in ("fraud", "suspicious")]
    fraud_tp = [r for r in fraud_pred if r["expected"] in ("fraud", "suspicious")]

    if fraud_pred:
        precision = len(fraud_tp) / len(fraud_pred)
    else:
        precision = 0.0

    if fraud_true:
        recall = len(fraud_tp) / len(fraud_true)
    else:
        recall = 0.0

    print()
    print("FRAUD DETECTION METRICS")
    print(f"  Precision: {precision:.1%} ({len(fraud_tp)}/{len(fraud_pred)} flagged orders are actually risky)")
    print(f"  Recall:    {recall:.1%} ({len(fraud_tp)}/{len(fraud_true)} risky orders detected)")
    print(f"  False Positives: {len(fraud_pred) - len(fraud_tp)} (legitimate orders flagged as fraud)")
    print()

    return passed, failed, precision, recall

if __name__ == "__main__":
    passed, failed, precision, recall = run_tests()
    sys.exit(0 if failed == 0 else 1)
