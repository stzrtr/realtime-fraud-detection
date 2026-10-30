"""
Generates realistic-LOOKING transaction history in bulk, fast -- instead
of sleeping in real time between transactions, this embeds a synthetic
`timestamp` in each message that reflects realistic spending patterns,
then sends everything to Kafka as quickly as the network allows.

This works because scorer_consumer.py reads "now" from the transaction's
`timestamp` FIELD, not from the wall-clock moment the message arrives --
so a burst sent in 2 minutes but carrying timestamps spread realistically
across 30 simulated days will be scored exactly as if it had actually
happened over 30 days. Realism and generation speed aren't in tension.

What makes it "realistic" rather than uniform noise:
  - Each user gets a persistent profile: a typical spend range, a few
    preferred merchants (weighted, not uniform), and a couple of "peak"
    hours (e.g. lunch, evening) transactions cluster around.
  - Inter-arrival gaps are drawn from a log-normal distribution (many
    short gaps, occasional long ones) instead of a flat uniform range --
    real transaction cadences are bursty, not evenly spaced.
  - Amounts are drawn from a per-user Gaussian, with an occasional
    larger "big purchase" mixed in (real spending isn't perfectly
    consistent either).
  - A small injected fraction of genuinely anomalous events (large
    amount, rapid-fire, new device) so the resulting dataset isn't 100%
    clean -- useful for later analysis, same spirit as producer.py.

Install: pip install confluent-kafka --break-system-packages
Run:     python generate_realistic_data.py --users 20 --days 30 --count 100000
"""

import argparse
import json
import math
import random
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer as Producer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "transactions"
USERS_FILE = "users.json"

MERCHANTS = {
    "Amazon": "retail", "Steam": "gaming", "Uber": "transport",
    "Starbucks": "food", "Shopee": "retail", "Grab": "transport", "Netflix": "entertainment",
}
LOCATIONS = ["Jakarta,ID", "Singapore,SG", "Bangkok,TH", "Manila,PH", "Kuala Lumpur,MY", "London,UK", "New York,US"]


def load_or_create_users(n_users, force_fresh=False):
    if not force_fresh:
        try:
            with open(USERS_FILE) as f:
                users = json.load(f)
            if users:
                if len(users) != n_users:
                    print(f"Note: {USERS_FILE} already has {len(users)} user(s) -- "
                          f"reusing it as-is, --users {n_users} is ignored. "
                          f"Pass --fresh-users to overwrite with {n_users} new users instead.")
                return users
        except FileNotFoundError:
            pass

    users = {}
    for i in range(1, n_users + 1):
        user_id = f"user_{i}"
        users[user_id] = {
            "type": random.choice(["local", "international"]),
            "home_location": random.choice(LOCATIONS),
            "card_id": f"card_{uuid.uuid4().hex[:8]}",
            "known_device": f"device_{uuid.uuid4().hex[:8]}",
        }
    with open(USERS_FILE, "w") as f:
        json.dump(users, f, indent=2)
    return users


def build_profile(user_id):
    """A persistent spending personality for this user, generated once
    and reused for every transaction -- this is what makes the same user's
    transactions look like they came from one consistent person, rather
    than every transaction being independently random."""
    random.seed(hash(user_id) & 0xFFFFFFFF)  # deterministic per user_id, reproducible runs
    mean_amount = random.uniform(15, 200)
    std_amount = mean_amount * random.uniform(0.2, 0.5)
    n_preferred = random.randint(2, 4)
    preferred_merchants = random.sample(list(MERCHANTS), n_preferred)
    # weight preferred merchants heavily, everything else lightly
    weights = {m: (5.0 if m in preferred_merchants else 0.5) for m in MERCHANTS}
    peak_hours = random.sample(range(24), 2)  # e.g. lunch + evening
    random.seed()  # reset to non-deterministic for everything downstream
    return {
        "mean_amount": mean_amount,
        "std_amount": std_amount,
        "merchant_weights": weights,
        "peak_hours": peak_hours,
    }


def sample_hour(peak_hours):
    """Weighted toward the user's peak hours, but not exclusively --
    real people don't ONLY transact at 12pm and 7pm."""
    if random.random() < 0.6:
        base = random.choice(peak_hours)
        return max(0, min(23, base + random.randint(-1, 1)))
    return random.randint(0, 23)


def sample_amount(profile):
    amount = random.gauss(profile["mean_amount"], profile["std_amount"])
    if random.random() < 0.03:  # occasional larger, legitimate purchase
        amount *= random.uniform(3, 8)
    return round(max(1.0, amount), 2)


def sample_merchant(profile):
    merchants = list(profile["merchant_weights"])
    weights = list(profile["merchant_weights"].values())
    return random.choices(merchants, weights=weights, k=1)[0]


def sample_gap_seconds(mu, sigma=0.8):
    """Log-normal inter-arrival time -- most gaps cluster near the mean,
    occasional long tail, matching bursty real-world cadences better than
    a flat uniform range would. `mu` is calibrated by the caller so the
    average gap actually matches the requested count/days/users target,
    instead of an arbitrary hardcoded value that would either finish too
    fast or force constant timeline wraparound."""
    return max(1.0, random.lognormvariate(mu=mu, sigma=sigma))


def main():
    parser = argparse.ArgumentParser(description="Generate realistic-looking bulk transaction data, fast.")
    parser.add_argument("--users", type=int, default=20, help="number of users if users.json doesn't exist yet")
    parser.add_argument("--days", type=int, default=30, help="span of simulated history, in days")
    parser.add_argument("--count", type=int, default=100000, help="total transactions to generate")
    parser.add_argument("--anomaly-rate", type=float, default=0.02,
                         help="fraction of transactions that are deliberately anomalous (0-1)")
    parser.add_argument("--flush-every", type=int, default=500,
                         help="batch size between Kafka flushes -- higher is faster, less durable if interrupted")
    parser.add_argument("--fresh-users", action="store_true",
                         help="ignore any existing users.json and generate --users new users from scratch")
    args = parser.parse_args()

    users = load_or_create_users(args.users, force_fresh=args.fresh_users)
    user_ids = list(users)
    profiles = {uid: build_profile(uid) for uid in user_ids}

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    start_time = datetime.now(timezone.utc) - timedelta(days=args.days)

    # calibrate the log-normal gap distribution so the average matches
    # what's actually needed to hit --count within --days -- sigma=0.8
    # keeps meaningful spread without making the tail absurd
    sigma = 0.8
    target_mean_gap = (args.days * 86400) / max(1, args.count / len(user_ids))
    mu = math.log(target_mean_gap) - (sigma ** 2) / 2

    # each user's own clock advances independently and MONOTONICALLY --
    # never moves backward, since scorer_consumer.py's rapid-fire window
    # math (`now - t`) breaks if timestamps go backward for the same user
    user_clocks = {uid: start_time + timedelta(seconds=random.uniform(0, target_mean_gap)) for uid in user_ids}
    last_emitted = {}   # last timestamp actually SENT per user -- what matters for
                         # the scorer's monotonicity, not the internal advancing clock
    active_users = list(user_ids)   # users still within the simulated window
    window_end = datetime.now(timezone.utc)

    print(f"Generating {args.count} transactions across {len(user_ids)} users "
          f"over {args.days} simulated days (anomaly rate {args.anomaly_rate:.0%}, "
          f"avg gap ~{target_mean_gap:.0f}s)...")

    sent = 0
    while sent < args.count:
        if not active_users:
            # every user's clock has reached the current window -- extend
            # the window forward rather than wrapping any clock backward
            window_end += timedelta(days=args.days)
            active_users = list(user_ids)

        user_id = random.choice(active_users)
        user = users[user_id]
        profile = profiles[user_id]

        user_clocks[user_id] += timedelta(seconds=sample_gap_seconds(mu, sigma))
        if user_clocks[user_id] > window_end:
            active_users.remove(user_id)   # this user is done until the window extends
            continue

        sim_time = user_clocks[user_id]
        # override just the hour/minute/second to match the user's
        # realistic pattern, keep the date from the advancing clock
        sim_time = sim_time.replace(hour=sample_hour(profile["peak_hours"]), minute=random.randint(0, 59),
                                     second=random.randint(0, 59))

        # the hour override above can occasionally land EARLIER than the
        # last timestamp actually sent for this user (e.g. clock advanced
        # into the afternoon, then got overridden back to an early-morning
        # peak hour on the same date). scorer_consumer.py's rapid-fire
        # window math assumes non-decreasing timestamps per user, so clamp
        # forward here rather than let it regress.
        if user_id in last_emitted and sim_time <= last_emitted[user_id]:
            sim_time = last_emitted[user_id] + timedelta(seconds=random.uniform(1, 5))
        last_emitted[user_id] = sim_time

        is_anomaly = random.random() < args.anomaly_rate

        if is_anomaly:
            amount = sample_amount(profile) * random.uniform(5, 15)   # amount_spike-style
            merchant = sample_merchant(profile)
            location = random.choice(LOCATIONS) if user["type"] != "local" else user["home_location"]
            device_id = f"device_{uuid.uuid4().hex[:8]}"              # new_device-style
        else:
            amount = sample_amount(profile)
            merchant = sample_merchant(profile)
            location = user["home_location"]
            device_id = user["known_device"]

        tx = {
            "transaction_id": str(uuid.uuid4()),
            "user_id": user_id,
            "card_id": user["card_id"],
            "amount": amount,
            "merchant": merchant,
            "category": MERCHANTS[merchant],
            "location": location,
            "device_id": device_id,
            "timestamp": sim_time.isoformat(),
        }

        producer.produce(TOPIC, key=user_id, value=json.dumps(tx).encode("utf-8"))
        sent += 1

        if sent % args.flush_every == 0:
            producer.flush()
            print(f"  {sent}/{args.count} sent...", end="\r")

    producer.flush()
    print(f"\nDone -- {sent} transactions sent, simulated span {start_time.date()} to {window_end.date()}.")


if __name__ == "__main__":
    main()
