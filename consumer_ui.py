"""
Consumer / Admin UI: a bank-employee-facing view of every transaction as
it's scored, with a filter by Approved / Blocked / Flagged / All.

Verdict is binary (approved / blocked) -- nothing here holds a
transaction for a live reviewer. `flagged` is a separate boolean for
mid-risk transactions that were still let through (approved) but are
worth a human looking at during a later batch audit, not in real time.

Runs a background thread consuming `transactions-scored` (published by
scorer_consumer.py) into SQLite, so the web page has something to query
and refresh without holding a live Kafka connection per page load.

Install: pip install flask confluent-kafka --break-system-packages
Run:     python consumer_ui.py
Open:    http://localhost:5002
"""

import json
import sqlite3
import threading
import time

from flask import Flask, request, render_template_string
from kafka import KafkaConsumer as Consumer

BOOTSTRAP_SERVERS = "localhost:9092"
SCORED_TOPIC = "transactions-scored"
DB_PATH = "admin_ui.db"

app = Flask(__name__)


def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = get_db()
    conn.execute("""
        CREATE TABLE IF NOT EXISTS transactions (
            transaction_id TEXT PRIMARY KEY,
            user_id TEXT, amount REAL, merchant TEXT, category TEXT,
            location TEXT, device_id TEXT, timestamp TEXT,
            score REAL, verdict TEXT, flagged INTEGER, reasons TEXT
        )
    """)
    conn.commit()
    conn.close()


def consume_loop():
    # 1. Initialize with keyword arguments instead of a dictionary
    consumer = Consumer(
        SCORED_TOPIC,  # Pass the topic straight in as the first argument
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="admin-ui",
        auto_offset_reset="earliest",
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),  # Decodes JSON automatically
    )

    # 2. Remove the old .subscribe() call (it's already subscribed above)
    conn = get_db()
    print("Admin UI: background consumer started")
    last_heartbeat = time.time()

    try:
        # 3. Use standard iteration instead of .poll()
        for msg in consumer:
            if time.time() - last_heartbeat > 300:
                print(f"Admin UI consumer: still alive, listening on '{SCORED_TOPIC}'")
                last_heartbeat = time.time()

            # The value is already deserialized into a dictionary by value_deserializer
            row = msg.value

            conn.execute("""
                INSERT OR REPLACE INTO transactions
                (transaction_id, user_id, amount, merchant, category, location,
                 device_id, timestamp, score, verdict, flagged, reasons)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                row.get("transaction_id"), row.get("user_id"), row.get("amount"),
                row.get("merchant"), row.get("category"), row.get("location"),
                row.get("device_id"), row.get("timestamp"), row.get("score"),
                row.get("verdict"), int(bool(row.get("flagged"))), row.get("reasons"),
            ))
            conn.commit()
    finally:
        consumer.close()


TEMPLATE = """
<!doctype html>
<html>
<head>
<meta http-equiv="refresh" content="10">
<title>Fraud Pipeline - Admin</title>
<style>
  body { font-family: system-ui, sans-serif; max-width: 1100px; margin: 2rem auto; padding: 0 1rem; color: #222; }
  h1 { font-size: 1.4rem; }
  .tabs a { margin-right: 1rem; text-decoration: none; color: #2563eb; font-size: 0.9rem; padding-bottom: 4px; }
  .tabs a.active { font-weight: bold; border-bottom: 2px solid #2563eb; }
  table { border-collapse: collapse; width: 100%; margin-top: 1rem; }
  th, td { text-align: left; padding: 6px 10px; border-bottom: 1px solid #ddd; font-size: 0.85rem; }
  .badge { padding: 2px 8px; border-radius: 10px; font-size: 0.75rem; color: white; }
  .approved { background: #6b7280; } .blocked { background: #b91c1c; }
  .flag-badge { background: #b45309; padding: 2px 8px; border-radius: 10px; font-size: 0.75rem; color: white; }
  small { color: #666; }
</style>
</head>
<body>
<h1>Admin -- transaction monitoring</h1>
<div class="tabs">
  <a href="{{ url_for('index', view='approved') }}" class="{{ 'active' if view=='approved' else '' }}">Approved ({{ counts.approved }})</a>
  <a href="{{ url_for('index', view='blocked') }}" class="{{ 'active' if view=='blocked' else '' }}">Blocked ({{ counts.blocked }})</a>
  <a href="{{ url_for('index', view='flagged') }}" class="{{ 'active' if view=='flagged' else '' }}">Flagged ({{ counts.flagged }})</a>
  <a href="{{ url_for('index', view='all') }}" class="{{ 'active' if view=='all' else '' }}">All ({{ total }})</a>
</div>
<small>Auto-refreshes every 10s. "Flagged" = let through, but worth a batch-audit look later -- not a live queue.</small>

<table>
<tr><th>Time</th><th>User</th><th>Amount</th><th>Merchant</th><th>Location</th><th>Verdict</th><th>Score</th><th>Reasons</th></tr>
{% for t in rows %}
<tr>
  <td>{{ t.timestamp[11:19] if t.timestamp else '' }}</td>
  <td>{{ t.user_id }}</td>
  <td>${{ "%.2f"|format(t.amount) }}</td>
  <td>{{ t.merchant }}</td>
  <td>{{ t.location }}</td>
  <td>
    <span class="badge {{ t.verdict }}">{{ t.verdict }}</span>
    {% if t.flagged %}<span class="flag-badge">flagged</span>{% endif %}
  </td>
  <td>{{ "%.2f"|format(t.score) }}</td>
  <td><small>{{ t.reasons }}</small></td>
</tr>
{% endfor %}
</table>
</body>
</html>
"""


@app.route("/")
def index():
    view = request.args.get("view", "flagged")
    conn = get_db()
    total = conn.execute("SELECT COUNT(*) c FROM transactions").fetchone()["c"]
    counts = {
        "approved": conn.execute("SELECT COUNT(*) c FROM transactions WHERE verdict='approved'").fetchone()["c"],
        "blocked": conn.execute("SELECT COUNT(*) c FROM transactions WHERE verdict='blocked'").fetchone()["c"],
        "flagged": conn.execute("SELECT COUNT(*) c FROM transactions WHERE flagged=1").fetchone()["c"],
    }

    if view == "approved":
        rows = conn.execute(
            "SELECT * FROM transactions WHERE verdict='approved' ORDER BY timestamp DESC LIMIT 200"
        ).fetchall()
    elif view == "blocked":
        rows = conn.execute(
            "SELECT * FROM transactions WHERE verdict='blocked' ORDER BY timestamp DESC LIMIT 200"
        ).fetchall()
    elif view == "flagged":
        rows = conn.execute(
            "SELECT * FROM transactions WHERE flagged=1 ORDER BY timestamp DESC LIMIT 200"
        ).fetchall()
    else:
        rows = conn.execute("SELECT * FROM transactions ORDER BY timestamp DESC LIMIT 200").fetchall()

    return render_template_string(TEMPLATE, rows=rows, view=view, total=total, counts=counts)


if __name__ == "__main__":
    init_db()
    t = threading.Thread(target=consume_loop, daemon=True)
    t.start()
    app.run(port=5002, debug=False)  # debug=False: avoids double-starting the consumer thread
