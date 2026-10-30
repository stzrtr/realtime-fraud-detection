"""
Trains LightGBM to predict `verdict` (approved/blocked) from
transactions_scored.csv, using ONLY the raw, pre-scoring features a real
transaction would have -- NOT `score` or `reasons`, since those are
literally what verdict was computed FROM (including them would be
leakage, not a finding).

IMPORTANT CAVEAT: this file's verdict was produced by scorer_consumer.py's
own deterministic rules, not real-world fraud. So this analysis answers
"which raw features let a model reconstruct the heuristic's decision",
not "which features predict real fraud". That's still a legitimate
thing to study (it tells you which signals the rules are actually
sensitive to) -- just don't present it as fraud-prediction accuracy.

`location` and `device_id` are included as regular categorical features
so this script works on any dataset where they vary -- in a single-user,
single-device sample they'll just show ~0 importance since there's no
variance to learn from. One thing worth watching on OTHER datasets: if
device_id is high-cardinality (e.g. a unique ID per transaction, as the
producer's device-randomizer stress-test mode generates), it can behave
like an ID column and dominate importance without being a real signal --
worth sanity-checking nunique() vs row count before trusting its ranking.

Install: pip install lightgbm scikit-learn pandas --break-system-packages
Run:     python analyze_verdict_drivers.py transactions_scored.csv
"""

import sys
import pandas as pd
import lightgbm as lgb
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, roc_auc_score, confusion_matrix


def build_features(df):
    df = df.copy()
    df["timestamp"] = pd.to_datetime(df["timestamp"], format="ISO8601")
    df = df.sort_values(["user_id", "timestamp"]).reset_index(drop=True)

    df["hour"] = df["timestamp"].dt.hour
    df["minute"] = df["timestamp"].dt.minute
    df["second"] = df["timestamp"].dt.second

    # seconds since this user's previous transaction -- a raw stand-in for
    # what the rapid_fire rule detects, computed independently of the
    # rule's own output (not from `reasons`, so this isn't leakage)
    df["seconds_since_prev_tx"] = (
        df.groupby("user_id")["timestamp"].diff().dt.total_seconds()
    )
    # first transaction per user has no previous -- fill with a large
    # number so it reads as "not rapid" rather than missing
    df["seconds_since_prev_tx"] = df["seconds_since_prev_tx"].fillna(9999)

    # NORMALIZED per-user: the raw gap above is already computed WITHIN
    # each user's own group (groupby), but it's still on one universal
    # scale -- a 60s gap is unusually fast for a user who normally waits
    # minutes, and unremarkable for a user who normally waits seconds.
    # This expresses the gap relative to THAT user's own typical cadence,
    # so "fast" means fast for them specifically, not fast in absolute
    # terms across everyone. Values well below 1.0 = faster than usual
    # for this user; near/above 1.0 = normal-or-slower for them.
    user_median_gap = df.groupby("user_id")["seconds_since_prev_tx"].transform("median")
    df["gap_relative_to_user_norm"] = df["seconds_since_prev_tx"] / user_median_gap.replace(0, pd.NA)
    df["gap_relative_to_user_norm"] = df["gap_relative_to_user_norm"].fillna(1.0)

    # whether the amount is a round multiple of 50 -- raw version of the
    # round_number rule, computed independently
    df["is_round_50"] = ((df["amount"] >= 50) & (df["amount"] % 50 == 0)).astype(int)

    return df


def main():
    if len(sys.argv) < 2:
        print("Usage: python analyze_verdict_drivers.py transactions_scored.csv")
        return
    path = sys.argv[1]

    df = pd.read_csv(path)
    print(f"Loaded {len(df)} rows, verdict counts: {df['verdict'].value_counts().to_dict()}\n")

    # note variance for context, but DON'T drop -- kept in so this script
    # generalizes to other datasets where location/device_id actually vary
    for col in ["location", "device_id"]:
        if col in df.columns:
            n_unique = df[col].nunique()
            if n_unique <= 1:
                print(f"Note: '{col}' has only {n_unique} unique value in this file -- "
                      f"will contribute ~0 importance here, but stays in the model "
                      f"since other datasets may vary on it.")

    df = build_features(df)
    df["merchant_enc"] = df["merchant"].astype("category")
    df["category_enc"] = df["category"].astype("category")
    df["location_enc"] = df["location"].astype("category")
    df["device_id_enc"] = df["device_id"].astype("category")
    df["user_id_enc"] = df["user_id"].astype("category")

    features = ["amount", "hour", "minute", "second",
                "seconds_since_prev_tx", "gap_relative_to_user_norm",
                "is_round_50", "merchant_enc", "category_enc", "location_enc",
                "device_id_enc", "user_id_enc"]
    categorical = ["merchant_enc", "category_enc", "location_enc", "device_id_enc", "user_id_enc"]

    X = df[features]
    y = (df["verdict"] == "blocked").astype(int)

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.25, stratify=y, random_state=42
    )

    model = lgb.LGBMClassifier(
        n_estimators=200, learning_rate=0.05, num_leaves=15,
        random_state=42,
    )
    model.fit(X_train, y_train, categorical_feature=categorical)

    y_pred = model.predict(X_test)
    y_proba = model.predict_proba(X_test)[:, 1]

    print("=== Test-set performance (small dataset -- treat as indicative, not conclusive) ===")
    print(classification_report(y_test, y_pred, target_names=["approved", "blocked"]))
    print(f"ROC-AUC: {roc_auc_score(y_test, y_proba):.3f}\n")

    print("=== Confusion matrix ===")
    print(pd.DataFrame(
        confusion_matrix(y_test, y_pred),
        index=["actual_approved", "actual_blocked"],
        columns=["pred_approved", "pred_blocked"],
    ), "\n")

    print("=== Which variables drive the verdict (feature importance) ===")
    importance = pd.Series(model.feature_importances_, index=features).sort_values(ascending=False)
    print(importance.to_string())


if __name__ == "__main__":
    main()

