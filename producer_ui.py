"""
Producer UI: manage users and send transactions to Kafka by hand from
a browser, instead of the fully-automated producer.py.

Account property:
  - local          : transactions are restricted to the user's home
                     country -- anything outside it is rejected outright,
                     the same way a bank might lock a card to domestic use
  - international   : no location restriction

There's no separate "fraud" account type -- every field (amount, location,
device, merchant) is freely editable on any account through the form
below, including a one-click "rapid burst" utility for stress-testing the
scorer's rules. The account property only controls whether a transaction
outside the home country is even allowed to be sent.

Install: pip install flask confluent-kafka --break-system-packages
Run:     python producer_ui.py
Open:    http://localhost:5001
"""

import json
import uuid
from datetime import datetime, timezone

from flask import Flask, request, redirect, url_for, render_template_string, session
from kafka import KafkaProducer as Producer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "transactions"
USERS_FILE = "users.json"

LOCATIONS = ["Jakarta,ID", "Singapore,SG", "Bangkok,TH", "Manila,PH", "Kuala Lumpur,MY", "London,UK", "New York,US"]


def country_of(location):
    """'Jakarta,ID' -> 'ID' -- used to enforce the local-only restriction."""
    return location.split(",")[-1].strip()
MERCHANTS = {
    "Amazon": "retail", "Steam": "gaming", "Uber": "transport",
    "Starbucks": "food", "Shopee": "retail", "Grab": "transport", "Netflix": "entertainment",
}
# categories a normal user profile is unlikely to have shopped in before --
# used by the "merchant category deviation" stress-test toggle
UNUSUAL_MERCHANTS = {
    "LuxuryWatches": "jewelry", "TechWorld": "electronics", "PrivateJetCharter": "travel",
}

app = Flask(__name__)
app.secret_key = "dev-only-not-for-production"  # needed for session to persist last-selected user
producer = Producer(bootstrap_servers=BOOTSTRAP_SERVERS)


def load_users():
    try:
        with open(USERS_FILE) as f:
            return json.load(f)
    except FileNotFoundError:
        return {}


def save_users(users):
    with open(USERS_FILE, "w") as f:
        json.dump(users, f, indent=2)


TEMPLATE = """
<!doctype html>
<html>
<head>
<title>Fraud Pipeline - Producer</title>
<style>
  body { font-family: system-ui, sans-serif; max-width: 900px; margin: 2rem auto; padding: 0 1rem; color: #222; }
  h1 { font-size: 1.4rem; } h2 { font-size: 1.1rem; margin-top: 2rem; }
  table { border-collapse: collapse; width: 100%; margin-top: 0.5rem; }
  th, td { text-align: left; padding: 6px 10px; border-bottom: 1px solid #ddd; font-size: 0.9rem; }
  .badge { padding: 2px 8px; border-radius: 10px; font-size: 0.75rem; color: white; }
  .local { background: #15803d; } .international { background: #2563eb; }
  form { background: #f7f7f8; padding: 1rem; border-radius: 8px; margin-top: 0.5rem; }
  label { display: block; font-size: 0.85rem; margin-top: 0.6rem; }
  input, select { width: 100%; padding: 6px; margin-top: 2px; box-sizing: border-box; }
  button { margin-top: 1rem; padding: 8px 16px; background: #2563eb; color: white; border: none; border-radius: 6px; cursor: pointer; }
  button.danger { background: #b91c1c; }
  .flash { background: #dcfce7; border: 1px solid #16a34a; padding: 8px 12px; border-radius: 6px; margin-bottom: 1rem; }
  .row { display: flex; gap: 1rem; } .row > div { flex: 1; }
</style>
</head>
<body>
<h1>Producer -- send transactions</h1>
{% if flash %}<div class="flash">{{ flash }}</div>{% endif %}

<h2>Users</h2>
<table>
<tr><th>User ID</th><th>Type</th><th>Home Location</th></tr>
{% for uid, u in users.items() %}
<tr>
  <td>{{ uid }}</td>
  <td><span class="badge {{ u.type }}">{{ u.type }}</span></td>
  <td>{{ u.home_location }}</td>
</tr>
{% endfor %}
</table>

<h2>Create a user</h2>
<form method="post" action="{{ url_for('create_user') }}">
  <div class="row">
    <div>
      <label>User ID</label>
      <input name="user_id" placeholder="e.g. user_alice" required>
    </div>
    <div>
      <label>Account property</label>
      <select name="type">
        <option value="local">Local (transactions outside home country rejected)</option>
        <option value="international">International (no location restriction)</option>
      </select>
    </div>
  </div>
  <label>Home location</label>
  <select name="home_location">
    {% for loc in locations %}<option value="{{ loc }}">{{ loc }}</option>{% endfor %}
  </select>
  <button type="submit">Create user</button>
</form>

<h2>Send a transaction</h2>
<form method="post" action="{{ url_for('send_transaction') }}">
  <label>User</label>
  <select name="user_id" required>
    {% for uid, u in users.items() %}
    <option value="{{ uid }}" {{ 'selected' if uid == selected_user else '' }}>{{ uid }} ({{ u.type }}, home: {{ u.home_location }})</option>
    {% endfor %}
  </select>

  <div class="row">
    <div>
      <label>Amount</label>
      <input type="number" step="0.01" name="amount" value="45.00" required>
    </div>
    <div>
      <label>Merchant</label>
      <select name="merchant">
        {% for m in merchants %}<option value="{{ m }}">{{ m }}</option>{% endfor %}
      </select>
    </div>
  </div>

  <label>Location for this transaction</label>
  <select name="location">
    <option value="__home__">Use account's home location</option>
    {% for loc in locations %}<option value="{{ loc }}">{{ loc }} (simulated -- may differ from home)</option>{% endfor %}
  </select>

  <label>Device ID (optional -- leave blank to reuse the account's known device)</label>
  <input name="device_id" placeholder="e.g. device_abc or leave blank">

  <button type="submit">Send transaction</button>
</form>

<h2>Stress-test the rules</h2>
<form method="post" action="{{ url_for('send_transaction') }}">
  <input type="hidden" name="preset" value="stress_test">
  <label>User</label>
  <select name="user_id" required>
    {% for uid, u in users.items() %}
    <option value="{{ uid }}" {{ 'selected' if uid == selected_user else '' }}>{{ uid }} ({{ u.type }})</option>
    {% endfor %}
  </select>

  <label>1. Rapid fire</label>
  <select name="rapid_fire_mode" onchange="document.getElementById('rf-custom').style.display = this.value === 'custom' ? 'flex' : 'none'">
    <option value="off">Off (send 1 transaction)</option>
    <option value="default" selected>Default (6 transactions, randomized 0.3-0.8s apart -- lands in the "blocked" tier)</option>
    <option value="custom">Custom</option>
  </select>
  <small>Intervals are randomized between min and max each time, not fixed -- more realistic than a
  perfectly even drip. The scorer's rapid-fire window is 5 seconds: count &lt; 3 = no signal,
  3-4 in-window = flagged, 5+ = blocked.</small>
  <div id="rf-custom" class="row" style="display:none; margin-top:6px;">
    <div><label>Count</label><input type="number" name="rapid_fire_count" value="6" min="1" max="50"></div>
    <div><label>Min interval (s)</label><input type="number" step="0.05" name="rapid_fire_interval_min" value="0.3" min="0"></div>
    <div><label>Max interval (s)</label><input type="number" step="0.05" name="rapid_fire_interval_max" value="0.8" min="0"></div>
  </div>

  <label>2. Amount far beyond average</label>
  <select name="amount_mode" onchange="document.getElementById('amt-custom').style.display = this.value === 'custom' ? 'flex' : 'none'">
    <option value="off">Off (normal amount, $5-$150)</option>
    <option value="default" selected>Default (large spike, $1500-$5000)</option>
    <option value="custom">Custom range</option>
  </select>
  <div id="amt-custom" class="row" style="display:none; margin-top:6px;">
    <div><label>Min</label><input type="number" step="0.01" name="amount_min" value="1500"></div>
    <div><label>Max</label><input type="number" step="0.01" name="amount_max" value="5000"></div>
  </div>

  <label><input type="checkbox" name="impossible_travel" value="1" checked style="width:auto; display:inline; margin-right:6px;">
  3. Impossible travel (switch locations between transactions)</label>
  <small>For "local" accounts this has no effect -- only one city per country exists in this demo's location list, so a local account can't demonstrate cross-city, same-country travel.</small>

  <label>5. Merchant category</label>
  <select name="merchant_mode" onchange="document.getElementById('merchant-custom').style.display = this.value === 'custom' ? 'block' : 'none'">
    <option value="unusual">Unusual merchants (jewelry, electronics, travel -- categories this profile has never touched)</option>
    <option value="random" selected>Random in known list (any of the normal merchants below, no deviation signal)</option>
    <option value="custom">Custom in known list (pick specific merchants)</option>
  </select>
  <div id="merchant-custom" style="display:none; margin-top:6px;">
    <small>Check one or more -- each transaction picks randomly among the checked merchants.</small><br>
    {% for m, c in merchants.items() %}
    <label style="display:inline-block; width:auto; margin-right:12px; font-weight:normal;">
      <input type="checkbox" name="custom_merchants" value="{{ m }}" style="width:auto; display:inline; margin-right:4px;">{{ m }} ({{ c }})
    </label>
    {% endfor %}
  </div>

  <label>4. Round number probability</label>
  <input type="number" name="round_number_prob" value="0" min="0" max="100" step="1">
  <small>% chance each transaction's amount gets forced to a multiple of $50. 100% = round numbers every time (unrealistic); 0% = never forced.</small>

  <label>6. New device probability</label>
  <input type="number" name="device_randomizer_prob" value="30" min="0" max="100" step="1">
  <small>% chance each transaction uses a brand-new device ID instead of the account's known one. 100% = an unfamiliar device every single transaction; 0% = always the known device.</small>

  <button type="submit" class="danger">Fire stress test</button>
</form>

</body>
</html>
"""


@app.route("/")
def index():
    users = load_users()
    flash = request.args.get("flash")
    selected_user = session.get("last_user_id")
    return render_template_string(TEMPLATE, users=users, locations=LOCATIONS,
                                   merchants=MERCHANTS, flash=flash, selected_user=selected_user)


@app.route("/create_user", methods=["POST"])
def create_user():
    users = load_users()
    user_id = request.form["user_id"].strip()
    if not user_id:
        return redirect(url_for("index", flash="User ID required"))
    users[user_id] = {
        "type": request.form["type"],
        "home_location": request.form["home_location"],
        "card_id": f"card_{uuid.uuid4().hex[:8]}",
        "known_device": f"device_{uuid.uuid4().hex[:8]}",
    }
    save_users(users)
    session["last_user_id"] = user_id
    return redirect(url_for("index", flash=f"Created {user_id} ({users[user_id]['type']})"))


def publish(tx):
    # kafka-python-ng expects .send() and requires the key to be encoded as bytes
    producer.send(
        TOPIC, 
        key=tx["user_id"].encode("utf-8"), 
        value=json.dumps(tx).encode("utf-8")
    )
    producer.flush()

@app.route("/send_transaction", methods=["POST"])
def send_transaction():
    users = load_users()
    user_id = request.form["user_id"]
    session["last_user_id"] = user_id  # remember it regardless of which branch below runs
    user = users.get(user_id)
    if not user:
        return redirect(url_for("index", flash="Unknown user"))

    if request.form.get("preset") == "stress_test":
        import random, time

        # 1. Rapid fire -- how many transactions, how randomly spaced apart.
        # Interval is randomized per-gap between min/max, not fixed --
        # closer to how a real burst (or an attacker's script with jitter)
        # actually behaves than a perfectly even drip.
        rapid_fire_mode = request.form.get("rapid_fire_mode", "default")
        if rapid_fire_mode == "off":
            count, interval_min, interval_max = 1, 0, 0
        elif rapid_fire_mode == "custom":
            count = int(request.form.get("rapid_fire_count", 6))
            interval_min = float(request.form.get("rapid_fire_interval_min", 0.3))
            interval_max = float(request.form.get("rapid_fire_interval_max", 0.8))
        else:  # default -- tuned to land in the scorer's "blocked" rapid-fire
               # tier (5+ transactions within its 5-second window)
            count, interval_min, interval_max = 6, 0.3, 0.8

        if interval_max < interval_min:
            interval_min, interval_max = interval_max, interval_min  # guard against a swapped range

        # 2. Amount far beyond average
        amount_mode = request.form.get("amount_mode", "default")
        if amount_mode == "off":
            amount_range = (5, 150)
        elif amount_mode == "custom":
            amount_range = (float(request.form.get("amount_min", 1500)),
                             float(request.form.get("amount_max", 5000)))
        else:  # default
            amount_range = (1500, 5000)

        # 3. Impossible travel -- alternate locations between transactions.
        # Has no effect for "local" accounts: only one city exists per
        # country in this demo's LOCATIONS list, so there's no same-country
        # alternate city to switch to without violating the account's own
        # restriction, which this stress test still respects.
        impossible_travel = request.form.get("impossible_travel") == "1"
        home_country = country_of(user["home_location"])
        if user["type"] == "local":
            location_options = [user["home_location"]]
        elif impossible_travel:
            location_options = LOCATIONS
        else:
            location_options = [user["home_location"]]

        # 4. Round number probability -- rolled independently per transaction
        round_number_prob = float(request.form.get("round_number_prob", 0)) / 100.0

        # 5. Merchant category
        merchant_mode = request.form.get("merchant_mode", "random")

        if merchant_mode == "unusual":
            merchant_pool = UNUSUAL_MERCHANTS
        elif merchant_mode == "custom":
            selected = request.form.getlist("custom_merchants")
            merchant_pool = {m: MERCHANTS[m] for m in selected if m in MERCHANTS}
            if not merchant_pool:
                merchant_pool = MERCHANTS  # nothing checked -- fall back rather than error
        else:  # random -- no deviation signal, just any merchant in the normal list
            merchant_pool = MERCHANTS

        # 6. New device probability -- rolled independently per transaction
        device_randomizer_prob = float(request.form.get("device_randomizer_prob", 0)) / 100.0

        for i in range(count):
            amount = round(random.uniform(*amount_range), 2)
            if random.random() < round_number_prob:
                amount = max(50, round(amount / 50) * 50)

            merchant = random.choice(list(merchant_pool))
            loc = random.choice(location_options)
            device_id = (f"device_{uuid.uuid4().hex[:8]}"
                         if random.random() < device_randomizer_prob else user["known_device"])

            tx = {
                "transaction_id": str(uuid.uuid4()),
                "user_id": user_id,
                "card_id": user["card_id"],
                "amount": amount,
                "merchant": merchant,
                "category": merchant_pool[merchant],
                "location": loc,
                "device_id": device_id,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            publish(tx)
            if interval_max > 0:
                time.sleep(random.uniform(interval_min, interval_max))

        return redirect(url_for("index", flash=f"Fired stress test for {user_id} ({count} transaction(s))"))

    location = request.form["location"]
    if location == "__home__":
        location = user["home_location"]

    # local accounts cannot transact outside their home country, period
    if user["type"] == "local" and country_of(location) != country_of(user["home_location"]):
        return redirect(url_for(
            "index",
            flash=f"Rejected: {user_id} is a local account, restricted to "
                  f"{country_of(user['home_location'])}, got {location}"
        ))

    merchant = request.form["merchant"]
    device_id = request.form.get("device_id", "").strip() or user["known_device"]

    tx = {
        "transaction_id": str(uuid.uuid4()),
        "user_id": user_id,
        "card_id": user["card_id"],
        "amount": float(request.form["amount"]),
        "merchant": merchant,
        "category": MERCHANTS.get(merchant, "unknown"),
        "location": location,
        "device_id": device_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    publish(tx)
    return redirect(url_for("index", flash=f"Sent ${tx['amount']:.2f} tx for {user_id} at {location}"))


if __name__ == "__main__":
    app.run(port=5001, debug=True)
