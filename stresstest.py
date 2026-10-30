"""
CLI stress-test tool -- fires a configurable burst of transactions at the
`transactions` Kafka topic for a specific user, so you can trigger the
scorer's rules from the terminal instead of the browser UI.

Reads users.json (shared with producer.py / producer_ui.py) so it uses
real, already-created accounts -- run producer_ui.py at least once to
create a user first, or create one via its "Create a user" form.

Usage:
  stresstest.py [user_id] [n_transactions] [random_low] [random_high]
                 [amt_low] [amt_high]
                 [--impossible-travel|-iT]
                 [--round-number-bias|-rNB PERCENT]
                 [--device-randomizer|-dR PERCENT]
                 [--unusual-merchants|-uR] [--merchants-known|-mK]

Positional arguments:
  user_id          existing user_id from users.json
  n_transactions   how many transactions to send
  random_low       minimum seconds between transactions (randomized per gap)
  random_high      maximum seconds between transactions
  amt_low          minimum transaction amount
  amt_high         maximum transaction amount

Flags:
  -iT, --impossible-travel        vary location per transaction (international
                                    accounts only -- no effect on "local" accounts,
                                    same restriction as the browser UI)
  -rNB, --round-number-bias PCT   probability (0-100) that any given
                                    transaction's amount is forced to a
                                    multiple of $50. Default 0 (never).
                                    100 = every transaction, which is
                                    unrealistically spammy -- see note below.
  -dR, --device-randomizer PCT    probability (0-100) that any given
                                    transaction uses a brand-new device_id
                                    instead of the account's known one.
                                    Default 0 (never). 100 = every
                                    transaction looks like an unfamiliar
                                    device, which is unrealistically spammy.
  -uR, --unusual-merchants        buy from unusual-category merchants (jewelry,
                                    electronics, travel) -- mutually exclusive with -mK
  -mK, --merchants-known          buy from the normal known merchant list -- this
                                    is also the DEFAULT if neither flag is given

Note on -rNB / -dR: these used to be flat on/off toggles, which meant
EVERY transaction in a burst triggered new_device and/or round_number --
unrealistic and makes the `reasons` column spam the same tags on every
row. They're now probabilities rolled independently per transaction, so
a burst can have a realistic mix (e.g. -dR 30 means roughly 30% of
transactions look like a new device, not all of them).

Install: pip install confluent-kafka --break-system-packages
Example:
  python stresstest.py user_1 6 0.3 0.8 1500 5000 -iT -rNB 20 -dR 30
  python stresstest.py user_2 3 1.0 2.0 50 200 -uR       # unusual merchants, no other rules triggered
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer as Producer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "transactions"
USERS_FILE = "users.json"

UNUSUAL_MERCHANTS = {
    "LuxuryWatches": "jewelry", "TechWorld": "electronics", "PrivateJetCharter": "travel",
}
MERCHANTS = {
    "Amazon": "retail", "Steam": "gaming", "Uber": "transport",
    "Starbucks": "food", "Shopee": "retail", "Grab": "transport", "Netflix": "entertainment",
}
LOCATIONS = ["Jakarta,ID", "Singapore,SG", "Bangkok,TH", "Manila,PH", "Kuala Lumpur,MY", "London,UK", "New York,US"]


def country_of(location):
    return location.split(",")[-1].strip()


def load_users():
    try:
        with open(USERS_FILE) as f:
            return json.load(f)
    except FileNotFoundError:
        return {}


def parse_args():
    parser = argparse.ArgumentParser(
        prog="stresstest",
        description="Fire a configurable burst of transactions at the fraud-detection pipeline.",
    )
    parser.add_argument("user_id", help="existing user_id from users.json")
    parser.add_argument("n_transactions", type=int, help="how many transactions to send")
    parser.add_argument("random_low", type=float, help="minimum seconds between transactions")
    parser.add_argument("random_high", type=float, help="maximum seconds between transactions")
    parser.add_argument("amt_low", type=float, help="minimum transaction amount")
    parser.add_argument("amt_high", type=float, help="maximum transaction amount")

    parser.add_argument("-iT", "--impossible-travel", action="store_true",
                         help="vary location per transaction (international accounts only)")
    parser.add_argument("-rNB", "--round-number-bias", type=float, default=0, metavar="PCT",
                         help="probability (0-100) each transaction's amount is forced to a "
                              "multiple of $50. Default 0.")
    parser.add_argument("-dR", "--device-randomizer", type=float, default=0, metavar="PCT",
                         help="probability (0-100) each transaction uses a brand-new device_id. "
                              "Default 0.")

    merchant_group = parser.add_mutually_exclusive_group()
    merchant_group.add_argument("-uR", "--unusual-merchants", action="store_true",
                                 help="buy from unusual-category merchants (jewelry, electronics, travel)")
    merchant_group.add_argument("-mK", "--merchants-known", action="store_true",
                                 help="buy from the normal known merchant list (this is also the default -- "
                                      "explicit flag provided for clarity/symmetry with -uR)")

    return parser.parse_args()


def main():
    args = parse_args()

    if args.random_high < args.random_low:
        args.random_low, args.random_high = args.random_high, args.random_low
    if args.amt_high < args.amt_low:
        args.amt_low, args.amt_high = args.amt_high, args.amt_low

    users = load_users()
    user = users.get(args.user_id)
    if not user:
        print(f"Unknown user_id '{args.user_id}'. Known users: {', '.join(users) or '(none -- create one via producer_ui.py first)'}")
        raise SystemExit(1)

    if args.impossible_travel and user["type"] == "local":
        print(f"Note: {args.user_id} is a 'local' account -- --impossible-travel has no effect "
              f"(only one city exists per country in this demo, so there's no same-country city "
              f"to switch to without violating the account's own restriction).")

    if not (0 <= args.round_number_bias <= 100):
        print("--round-number-bias must be between 0 and 100")
        raise SystemExit(1)
    if not (0 <= args.device_randomizer <= 100):
        print("--device-randomizer must be between 0 and 100")
        raise SystemExit(1)
    round_number_prob = args.round_number_bias / 100.0
    device_randomizer_prob = args.device_randomizer / 100.0

    location_options = LOCATIONS if (args.impossible_travel and user["type"] != "local") else [user["home_location"]]

    # merchant pool: -uR switches to unusual-category merchants; -mK is
    # explicitly the known list (same as doing nothing -- default is
    # "random in known list" either way)
    merchant_pool = UNUSUAL_MERCHANTS if args.unusual_merchants else MERCHANTS

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})

    print(f"Firing {args.n_transactions} transaction(s) for {args.user_id} "
          f"(amount ${args.amt_low}-${args.amt_high}, interval {args.random_low}s-{args.random_high}s apart, "
          f"impossible_travel={args.impossible_travel}, round_number_bias={args.round_number_bias}%, "
          f"device_randomizer={args.device_randomizer}%, "
          f"merchants={'unusual' if args.unusual_merchants else 'known'})")

    for i in range(args.n_transactions):
        amount = round(random.uniform(args.amt_low, args.amt_high), 2)
        if random.random() < round_number_prob:
            amount = max(50, round(amount / 50) * 50)

        merchant = random.choice(list(merchant_pool))
        location = random.choice(location_options)
        device_id = (f"device_{uuid.uuid4().hex[:8]}"
                     if random.random() < device_randomizer_prob else user["known_device"])

        tx = {
            "transaction_id": str(uuid.uuid4()),
            "user_id": args.user_id,
            "card_id": user["card_id"],
            "amount": amount,
            "merchant": merchant,
            "category": merchant_pool[merchant],
            "location": location,
            "device_id": device_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

        producer.produce(TOPIC, key=args.user_id, value=json.dumps(tx).encode("utf-8"))
        producer.flush()
        print(f"  [{i + 1}/{args.n_transactions}] ${amount:>8.2f}  {merchant:12} {location:16} device={device_id}")

        if i < args.n_transactions - 1:
            time.sleep(random.uniform(args.random_low, args.random_high))

    print("Done.")


if __name__ == "__main__":
    main()
