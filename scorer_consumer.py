"""
Reads from `transactions`, applies rules (rolling average, rapid-fire,
impossible travel, new-device, merchant-category deviation, round-number
bias), publishes flagged events to `alerts`, publishes EVERY scored
transaction to `transactions-scored` (consumed by the admin UI), and
appends every scored transaction to a CSV file.

Install: pip install confluent-kafka --break-system-packages
Run:     python scorer_consumer.py
"""

import csv
import json
import os
from datetime import datetime, timezone
from collections import defaultdict, deque

from kafka import KafkaConsumer as Consumer
from kafka import KafkaProducer as Producer

BOOTSTRAP_SERVERS = "localhost:9092"
IN_TOPIC = "transactions"
ALERT_TOPIC = "alerts"
SCORED_TOPIC = "transactions-scored"
CSV_PATH = "transactions_scored.csv"

RAPID_FIRE_WINDOW_SECONDS = 5
# Tiered rapid-fire severity: x < y < z
#   count within window <  X : not enough to trigger anything
#   X <= count          <  Y : flagged tier
#   Y <= count               : blocked tier (Z documents the upper
#                               reference point; anything at or beyond it
#                               is still the same "blocked" severity, just
#                               more evidence of the same pattern)
RAPID_FIRE_X = 3   # minimum transactions in-window before rapid-fire counts at all
RAPID_FIRE_Y = 5   # at or above this count, escalate from flagged to blocked
RAPID_FIRE_Z = 8   # reference point for "clearly severe" -- same tier as Y, kept as a named constant for tuning/reporting
RAPID_FIRE_TRACK = 20  # how many recent timestamps per user to keep around for counting
LARGE_AMOUNT_MULTIPLIER = 5

# Pass the topic directly as the first argument, followed by keyword parameters
consumer = Consumer(
    IN_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id="fraud-scorer",
    auto_offset_reset="earliest",
    value_deserializer=lambda x: json.loads(x.decode("utf-8")) # Decodes JSON automatically
)

consumer.subscribe([IN_TOPIC])

producer = Producer(bootstrap_servers=BOOTSTRAP_SERVERS)

# --- per-user state, the same shape Flink would keep in keyed state ---
user_amount_history = defaultdict(lambda: deque(maxlen=50))
user_recent_timestamps = defaultdict(lambda: deque(maxlen=RAPID_FIRE_TRACK))
user_last_location = {}
user_known_devices = defaultdict(set)
user_merchant_categories = defaultdict(set)

CSV_FIELDS = [
    "transaction_id", "user_id", "card_id", "amount", "merchant", "category",
    "location", "device_id", "timestamp", "score", "verdict", "flagged", "reasons",
]


def ensure_csv_header():
    if not os.path.exists(CSV_PATH):
        with open(CSV_PATH, "w", newline="") as f:
            csv.DictWriter(f, fieldnames=CSV_FIELDS).writeheader()


def append_to_csv(row):
    with open(CSV_PATH, "a", newline="") as f:
        csv.DictWriter(f, fieldnames=CSV_FIELDS).writerow(
            {k: row.get(k, "") for k in CSV_FIELDS}
        )


def score_transaction(tx):
    reasons = []
    score = 0.0
    user_id = tx["user_id"]
    now = datetime.fromisoformat(tx["timestamp"])

    # Rule 1: amount far above this user's rolling average
    history = user_amount_history[user_id]
    if len(history) >= 5:
        avg = sum(history) / len(history)
        if avg > 0 and tx["amount"] > avg * LARGE_AMOUNT_MULTIPLIER:
            score += 0.5
            reasons.append("amount_spike")
    history.append(tx["amount"])

    # Rule 2: rapid-fire, same card, many transactions in a short window --
    # tiered severity based on how many land within RAPID_FIRE_WINDOW_SECONDS
    ts_deque = user_recent_timestamps[user_id]
    ts_deque.append(now)
    window_count = sum(1 for t in ts_deque if (now - t).total_seconds() <= RAPID_FIRE_WINDOW_SECONDS)

    if window_count >= RAPID_FIRE_Y:
        # y <= count: blocked-tier severity -- weighted to clear the
        # BLOCK_THRESHOLD on its own even with no other rule contributing.
        # Z doesn't change the verdict (already blocked past Y), but labels
        # the reason distinctly once it's clearly severe, for audit clarity.
        score += 0.75
        label = "rapid_fire_severe" if window_count >= RAPID_FIRE_Z else "rapid_fire_blocked"
        reasons.append(f"{label}(n={window_count})")
    elif window_count >= RAPID_FIRE_X:
        # x <= count < y: flagged-tier severity
        score += 0.4
        reasons.append(f"rapid_fire_flagged(n={window_count})")
    # count < x: not enough transactions in-window to count as rapid-fire at all

    # Rule 3: impossible travel, location changed within a short window
    last = user_last_location.get(user_id)
    if last and last["location"] != tx["location"]:
        gap = (now - last["timestamp"]).total_seconds()
        if gap < 60:
            score += 0.6
            reasons.append("impossible_travel")
    user_last_location[user_id] = {"location": tx["location"], "timestamp": now}

    # Rule 4: new device -- this device_id has never been seen for this user
    device_id = tx.get("device_id")
    known_devices = user_known_devices[user_id]
    if device_id:
        if known_devices and device_id not in known_devices:
            score += 0.35
            reasons.append("new_device")
        known_devices.add(device_id)

    # Rule 5: merchant category deviation -- user has an established
    # shopping profile (10+ transactions) and this category is new for them
    categories = user_merchant_categories[user_id]
    category = tx.get("category", "unknown")
    if len(history) >= 10 and categories and category not in categories:
        score += 0.25
        reasons.append("category_deviation")
    categories.add(category)

    # Rule 6: round-number bias -- fraud/card-testing skews toward
    # suspiciously round amounts more than organic spending does
    if tx["amount"] >= 50 and tx["amount"] % 50 == 0:
        score += 0.15
        reasons.append("round_number")

    score = min(score, 1.0)
    # Two verdicts, not three: nothing here actively holds a transaction
    # for a human to look at, so a mid-risk score shouldn't produce a
    # state that implies someone's reviewing it live. Mid-risk scores are
    # let through (verdict=approved) but marked `flagged=True` -- meant
    # for later batch audit, not a live queue. High-risk scores are
    # hard-blocked outright and don't need the flag too.
    BLOCK_THRESHOLD = 0.7
    FLAG_THRESHOLD = 0.35

    verdict = "blocked" if score >= BLOCK_THRESHOLD else "approved"
    flagged = FLAG_THRESHOLD <= score < BLOCK_THRESHOLD
    return score, verdict, flagged, reasons


def handle(tx):
    score, verdict, flagged, reasons = score_transaction(tx)
    row = {
        **tx, "score": round(score, 2), "verdict": verdict,
        "flagged": flagged, "reasons": ";".join(reasons),
    }

    append_to_csv(row)

    # Use .send() and ensure key is bytes
    producer.send(
        SCORED_TOPIC, 
        key=tx["user_id"].encode("utf-8"), 
        value=json.dumps(row).encode("utf-8")
    )

    if verdict == "blocked" or flagged:
        producer.send(
            ALERT_TOPIC, 
            key=tx["user_id"].encode("utf-8"), 
            value=json.dumps(row).encode("utf-8")
        )

    GREEN, YELLOW, RED, RESET = "\033[92m", "\033[93m", "\033[91m", "\033[0m"

    verdict_color = RED if verdict == "blocked" else GREEN
    padded_verdict = f"{verdict.upper():8}"          # pad the plain text first
    verdict_text = f"{verdict_color}{padded_verdict}{RESET}"  # then wrap in color, so escape codes don't count toward the width
    flag_marker = f" {YELLOW}[FLAGGED]{RESET}" if flagged else ""

    print(f"[{verdict_text}] {tx['user_id']} ${tx['amount']:>8.2f}  score={score:.2f}  {reasons}{flag_marker}")


if __name__ == "__main__":
    ensure_csv_header()
    print(f"Consuming '{IN_TOPIC}', writing scored rows to {CSV_PATH} ... Ctrl+C to stop")
    try:
        for msg in consumer:
            tx = msg.value  # Automatically handled by value_deserializer
            handle(tx)
    except KeyboardInterrupt:
        pass    
    finally:
        consumer.close()
        producer.flush()
