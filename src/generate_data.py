#!/usr/bin/env python3
"""
Synthetic JSON data generator for the "Build Data Pipelines with Lakeflow Spark
Declarative Pipelines" course project (orders / status / customers).

Output layout (newline-delimited JSON, one object per line)::

    <out>/orders/00.json      order_id, order_timestamp, customer_id, notifications
    <out>/status/00.json      order_id, order_status, status_timestamp
    <out>/customers/00.json   customer_id, name, email, address, city, state,
                              zip_code, operation, timestamp
    <out>/_expected.json      reference numbers (what the pipelines should produce)

Schemas mirror the course screenshots: ids and timestamps are integers, and
timestamps are Unix epoch SECONDS (the pipelines convert them with timestamp()).
Auto Loader's read_files() adds the `_rescued_data` column itself, so it is
NOT written to the files.

Row counts
----------
Everything is driven by --orders (default 10,000). The other two entities are
derived from it with ratios you can override, or you can pass absolute counts:

    customers : 0.25 x orders  -> 2,500 CDC rows (80% insert / 18% update / 2% delete)
    statuses  : 3.5  x orders  -> 35,000 rows (lifecycle events per order)

Faulty records
--------------
A configurable share of rows is deliberately broken so that the course's data
quality expectations have something to catch. Only faults that WARN or DROP
ROWS are generated. Faults that would FAIL the pipeline update
(ON VIOLATION FAIL UPDATE, e.g. customer_id IS NULL) are never generated.

Standard library + Faker only. Deterministic for a given --seed.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from bisect import bisect_left
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

# ----------------------------------------------------------------------------
# 1. CONFIGURATION  (edit the defaults here, or override on the command line)
# ----------------------------------------------------------------------------


@dataclass
class Config:
    # --- volumes -----------------------------------------------------------
    orders: int = 10_000
    # Absolute counts win over ratios when given (None = derive from ratio).
    customers: int | None = None          # total rows in the customers CDC feed
    statuses: int | None = None           # total rows in the status feed
    customers_ratio: float = 0.25         # customer CDC rows per order
    statuses_ratio: float = 3.5           # status events per order

    # Mix of customer CDC operations (should sum to 1.0)
    insert_share: float = 0.80
    update_share: float = 0.18
    delete_share: float = 0.02

    # --- time window (UTC) -------------------------------------------------
    # Expectations in the pipelines use this cutoff: "order_timestamp > '2021-12-26'".
    cutoff_date: str = "2021-12-26"
    days: int = 30                        # length of the order window
    signup_days: int = 90                 # customers sign up in the N days before the cutoff

    # --- ids ---------------------------------------------------------------
    first_order_id: int = 75_123
    first_customer_id: int = 22_000

    # --- faulty-record rates (fraction of the rows of that entity) ---------
    # orders
    bad_notifications_rate: float = 0.02   # notifications not in ('Y','N')       -> WARN
    old_order_timestamp_rate: float = 0.015  # order before the cutoff            -> DROP ROW
    # status
    bad_status_label_rate: float = 0.02    # typo / unknown status label          -> WARN
    old_status_timestamp_rate: float = 0.01  # status before the cutoff           -> DROP ROW
    # customers (applied to INSERT/UPDATE rows only)
    null_operation_rate: float = 0.005     # operation IS NULL                    -> DROP ROW
    null_name_rate: float = 0.005          # name IS NULL (non-delete)            -> DROP ROW
    bad_email_rate: float = 0.01           # malformed email                      -> DROP ROW
    null_address_rate: float = 0.005       # address/city/state/zip NULL          -> DROP ROW

    # --- output ------------------------------------------------------------
    batches: int = 1                       # 1 => 00.json only; N => 00.json ... N-1
    insert_label: str = "NEW"              # label for new customers (see README)
    update_label: str = "UPDATE"
    delete_label: str = "DELETE"
    seed: int = 42
    out: str = "data"
    shuffle_customers: bool = True         # CDC rows in random order -> shows why SEQUENCE BY matters


# Order lifecycle: state -> list of (next_state, probability). Probabilities that do
# not add up to 1 leave the remainder as "the order stops here" (still in flight /
# finished), which is what produces the realistic spread of 1..N events per order.
# Labels follow the course (note the single-l spelling "canceled").
TRANSITIONS: dict[str, list[tuple[str, float]]] = {
    "placed":                  [("preparing", 0.90), ("canceled", 0.04)],
    "preparing":               [("on the way", 0.85), ("canceled", 0.03)],
    "on the way":              [("delivered", 0.80), ("reported shipping error", 0.04)],
    "reported shipping error": [("delivered", 0.70), ("canceled", 0.30)],
    "delivered":               [("return requested", 0.12)],
    "return requested":        [("return picked up", 0.85), ("return canceled", 0.10)],
    "return picked up":        [("return processed", 0.90)],
    "canceled":                [],
    "return canceled":         [],
    "return processed":        [],
}

# (min, max) delay in seconds between a state and the next one
DELAYS: dict[str, tuple[int, int]] = {
    "preparing":               (10 * 60, 6 * 3600),
    "on the way":              (2 * 3600, 36 * 3600),
    "delivered":               (6 * 3600, 72 * 3600),
    "reported shipping error": (1 * 3600, 24 * 3600),
    "canceled":                (10 * 60, 24 * 3600),
    "return requested":        (1 * 86400, 10 * 86400),
    "return picked up":        (1 * 86400, 4 * 86400),
    "return processed":        (1 * 86400, 7 * 86400),
    "return canceled":         (1 * 3600, 2 * 86400),
}

# The labels the *course expectation* accepts (demo 10 screenshot). Three real
# statuses are deliberately missing from it, so they raise warnings naturally:
VALID_STATUS_LABELS = {
    "on the way", "canceled", "return canceled", "delivered",
    "return processed", "placed", "preparing",
}

# Injected faulty values
BAD_NOTIFICATIONS = ["y", "n", "yes", "no", "X", "1", "TRUE", ""]
BAD_STATUS_LABELS = ["shiped", "deliverd", "ON THE WAY", "cancelled", "in_transit", "unknown", "pending", "returned"]
BAD_EMAILS = ["not-an-email", "john.doe@@example.com", "jane.doe.example.com", "@example.com", "user@", "bad email@example.com"]

DAY = 86_400

# ----------------------------------------------------------------------------
# 2. HELPERS
# ----------------------------------------------------------------------------


def epoch(dt: datetime) -> int:
    return int(dt.replace(tzinfo=timezone.utc).timestamp())


def write_jsonl(path: Path, rows) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    n = 0
    with path.open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, separators=(",", ":")) + "\n")
            n += 1
    return n


def pick_indices(rng: random.Random, n: int, count: int, exclude: set[int] | None = None) -> list[int]:
    """Pick `count` distinct indices in [0, n) that are not in `exclude`."""
    exclude = exclude or set()
    pool = [i for i in range(n) if i not in exclude]
    count = min(count, len(pool))
    return rng.sample(pool, count)


def hour_weights() -> list[float]:
    """Relative order volume per hour of day (peaks at lunch and in the evening)."""
    w = [1, 1, 1, 1, 1, 2, 3, 5, 6, 6, 7, 9, 10, 9, 7, 6, 6, 7, 9, 10, 9, 6, 3, 2]
    return [x / sum(w) for x in w]


def resolve_counts(cfg: Config) -> tuple[int, int, int]:
    customers = cfg.customers if cfg.customers is not None else round(cfg.orders * cfg.customers_ratio)
    statuses = cfg.statuses if cfg.statuses is not None else round(cfg.orders * cfg.statuses_ratio)
    return cfg.orders, customers, statuses


# ----------------------------------------------------------------------------
# 3. CUSTOMERS  (CDC feed)
# ----------------------------------------------------------------------------


def build_customers(cfg: Config, rng: random.Random, total: int):
    """Return (cdc_rows, unique_customer_ids, stats). Rows carry a hidden `_batch` key."""
    from faker import Faker  # imported here so --help works without Faker installed

    fake = Faker("en_US")
    Faker.seed(cfg.seed)

    n_delete = round(total * cfg.delete_share)
    n_update = round(total * cfg.update_share)
    n_insert = total - n_update - n_delete
    if n_insert < 1:
        raise SystemExit("customers count too small for the configured insert/update/delete mix")
    n_update = min(n_update, n_insert * 3)          # keep updates plausible
    n_delete = min(n_delete, n_insert)

    cutoff = datetime.strptime(cfg.cutoff_date, "%Y-%m-%d")
    signup_start = epoch(cutoff - timedelta(days=cfg.signup_days))
    signup_end = epoch(cutoff)                      # customers exist before the first order
    window_end = epoch(cutoff + timedelta(days=cfg.days + 1))

    def profile(cid: int) -> dict:
        return {
            "customer_id": cid,
            "name": fake.name(),
            "email": fake.safe_email(),
            "address": fake.street_address(),
            "city": fake.city(),
            "state": fake.state_abbr(include_territories=False, include_freely_associated_states=False),
            "zip_code": fake.postcode(),
        }

    ids = [cfg.first_customer_id + i for i in range(n_insert)]
    state: dict[int, dict] = {}
    first_ts: dict[int, int] = {}
    rows: list[dict] = []

    for cid in ids:
        ts = rng.randint(signup_start, signup_end - 1)
        state[cid] = profile(cid)
        first_ts[cid] = ts
        rows.append({**state[cid], "operation": cfg.insert_label, "timestamp": ts, "_kind": "insert"})

    # deletes happen last for a customer; pick victims first so updates can avoid them
    deleted = set(rng.sample(ids, n_delete))
    updatable = [c for c in ids if c not in deleted] + list(deleted)
    last_ts = dict(first_ts)

    for _ in range(n_update):
        cid = rng.choice(updatable)
        ts = rng.randint(first_ts[cid] + 3600, max(first_ts[cid] + 7200, window_end - 3 * DAY))
        # an update changes contact details, the person stays the same
        new = profile(cid)
        new["name"] = state[cid]["name"]
        state[cid] = new
        last_ts[cid] = max(last_ts[cid], ts)
        rows.append({**new, "operation": cfg.update_label, "timestamp": ts, "_kind": "update"})

    for cid in deleted:
        ts = rng.randint(last_ts[cid] + 3600, last_ts[cid] + 3600 + 2 * DAY)   # strictly the latest event
        rows.append({
            "customer_id": cid, "name": None, "email": None, "address": None, "city": None,
            "state": None, "zip_code": None, "operation": cfg.delete_label, "timestamp": ts,
            "_kind": "delete",
        })

    # ---- inject faults (INSERT / UPDATE rows only; never customer_id, never DELETE rows)
    editable = [i for i, r in enumerate(rows) if r["_kind"] != "delete"]
    used: set[int] = set()
    stats = {"null_operation": 0, "null_name": 0, "bad_email": 0, "null_address": 0}

    def take(rate: float) -> list[int]:
        k = round(len(editable) * rate)
        pool = [i for i in editable if i not in used]
        chosen = rng.sample(pool, min(k, len(pool)))
        used.update(chosen)
        return chosen

    for i in take(cfg.null_operation_rate):
        rows[i]["operation"] = None
        rows[i]["_fault"] = "null_operation"; stats["null_operation"] += 1
    for i in take(cfg.null_name_rate):
        rows[i]["name"] = None
        rows[i]["_fault"] = "null_name"; stats["null_name"] += 1
    for i in take(cfg.bad_email_rate):
        rows[i]["email"] = rng.choice(BAD_EMAILS)
        rows[i]["_fault"] = "bad_email"; stats["bad_email"] += 1
    for i in take(cfg.null_address_rate):
        field_ = rng.choice(["address", "city", "state", "zip_code"])
        rows[i][field_] = None
        rows[i]["_fault"] = "null_address"; stats["null_address"] += 1

    # ---- expected pipeline outcome (computed from the clean rows, replayed by timestamp)
    clean = [r for r in rows if "_fault" not in r]
    live: dict[int, bool] = {}
    for r in sorted(clean, key=lambda r: r["timestamp"]):
        live[r["customer_id"]] = r["_kind"] != "delete"
    stats.update({
        "rows": len(rows),
        "insert": sum(r["_kind"] == "insert" for r in rows),
        "update": sum(r["_kind"] == "update" for r in rows),
        "delete": sum(r["_kind"] == "delete" for r in rows),
        "expected_clean_rows": len(clean),
        "expected_scd1_rows": sum(1 for v in live.values() if v),
    })

    # ---- batch assignment: all INSERTs land in batch 0, later changes spread over the rest
    for r in rows:
        if cfg.batches <= 1 or r["_kind"] == "insert":
            r["_batch"] = 0
        else:
            r["_batch"] = rng.randint(1, cfg.batches - 1)
    if cfg.shuffle_customers:
        rng.shuffle(rows)
    return rows, ids, stats


# ----------------------------------------------------------------------------
# 4. ORDERS
# ----------------------------------------------------------------------------


def build_orders(cfg: Config, rng: random.Random, total: int, customer_ids: list[int]):
    cutoff = datetime.strptime(cfg.cutoff_date, "%Y-%m-%d")
    # Valid orders start one day AFTER the cutoff, so results do not depend on the
    # session time zone of the pipeline (boundary is a full day away).
    start = epoch(cutoff) + DAY
    hw = hour_weights()
    cum, acc = [], 0.0
    for w in hw:
        acc += w
        cum.append(acc)

    stamps = []
    for _ in range(total):
        day = rng.randrange(cfg.days)
        hour = bisect_left(cum, rng.random() * acc)
        stamps.append(start + day * DAY + min(hour, 23) * 3600 + rng.randrange(3600))
    stamps.sort()

    n_cust = len(customer_ids)
    orders = []
    for i, ts in enumerate(stamps):
        # a few customers order a lot, most order rarely (skewed pick)
        cust = customer_ids[int(n_cust * rng.random() ** 2)]
        orders.append({
            "order_id": cfg.first_order_id + i,
            "order_timestamp": ts,
            "customer_id": cust,
            "notifications": rng.choice(("Y", "N")),
            "_true_ts": ts,     # internal: status events are built from the real time, even if the order row is corrupted
        })

    stats = {"rows": total, "bad_notifications": 0, "old_order_timestamp": 0}
    used: set[int] = set()
    for i in pick_indices(rng, total, round(total * cfg.bad_notifications_rate)):
        orders[i]["notifications"] = rng.choice(BAD_NOTIFICATIONS)
        used.add(i); stats["bad_notifications"] += 1
    old_lo, old_hi = epoch(cutoff) - 6 * DAY, epoch(cutoff) - DAY
    dropped_ids: set[int] = set()
    for i in pick_indices(rng, total, round(total * cfg.old_order_timestamp_rate), exclude=used):
        orders[i]["order_timestamp"] = rng.randint(old_lo, old_hi)
        dropped_ids.add(orders[i]["order_id"]); stats["old_order_timestamp"] += 1

    kept = [o for o in orders if o["order_id"] not in dropped_ids]
    stats["expected_orders_silver_rows"] = len(kept)
    stats["expected_gold_orders_by_date_rows"] = len({
        datetime.fromtimestamp(o["order_timestamp"], tz=timezone.utc).date() for o in kept
    })
    return orders, dropped_ids, stats


# ----------------------------------------------------------------------------
# 5. STATUS  (order lifecycle events)
# ----------------------------------------------------------------------------


def next_state(rng: random.Random, state: str) -> str | None:
    r, acc = rng.random(), 0.0
    for nxt, p in TRANSITIONS[state]:
        acc += p
        if r < acc:
            return nxt
    return None


def build_status(cfg: Config, rng: random.Random, orders: list[dict], target: int, dropped_orders: set[int]):
    # 1) random walk through the lifecycle for each order
    paths: list[list[str]] = []
    for _ in orders:
        path = ["placed"]
        while (nxt := next_state(rng, path[-1])) is not None:
            path.append(nxt)
        paths.append(path)

    # 2) fit the total to the requested size by trimming / extending random paths
    total = sum(len(p) for p in paths)
    idx = list(range(len(paths)))
    guard, max_iter = 0, 200 * (abs(total - target) + 100)
    while total != target and guard < max_iter:
        guard += 1
        i = rng.choice(idx)
        if total > target and len(paths[i]) > 1:
            paths[i].pop(); total -= 1
        elif total < target:
            options = TRANSITIONS[paths[i][-1]]
            if options:
                paths[i].append(rng.choice(options)[0]); total += 1
    if total != target:
        print(f"warning: could only reach {total:,} status rows (requested {target:,})", file=sys.stderr)

    # 3) timestamps
    events = []   # [order_index, label, ts]
    for oi, (order, path) in enumerate(zip(orders, paths)):
        ts = order["_true_ts"]
        for step, label in enumerate(path):
            if step > 0:
                lo, hi = DELAYS[label]
                ts += rng.randint(lo, hi)
            events.append([oi, label, ts])
    rows = [
        {"order_id": orders[oi]["order_id"], "order_status": label, "status_timestamp": ts}
        for oi, label, ts in events
    ]
    # Statuses of orders whose order_timestamp was corrupted keep their real, valid
    # timestamps: they survive status_silver but fall out of the join with orders_silver.

    # Arrival order = real event time, sorted BEFORE faults are injected so that rows with a
    # corrupted timestamp stay scattered through the file instead of piling up at the top.
    rows.sort(key=lambda r: (r["status_timestamp"], r["order_id"]))

    # 4) faults
    stats = {"rows": len(rows), "bad_status_label": 0, "old_status_timestamp": 0}
    n = len(rows)
    used: set[int] = set()
    for i in pick_indices(rng, n, round(n * cfg.bad_status_label_rate)):
        rows[i]["order_status"] = rng.choice(BAD_STATUS_LABELS)
        used.add(i); stats["bad_status_label"] += 1
    old_lo = epoch(datetime.strptime(cfg.cutoff_date, "%Y-%m-%d")) - 6 * DAY
    old_hi = epoch(datetime.strptime(cfg.cutoff_date, "%Y-%m-%d")) - DAY
    old_idx = set(pick_indices(rng, n, round(n * cfg.old_status_timestamp_rate), exclude=used))
    for i in old_idx:
        rows[i]["status_timestamp"] = rng.randint(old_lo, old_hi)
        stats["old_status_timestamp"] += 1

    # 5) expected pipeline outcome
    silver = [r for i, r in enumerate(rows) if i not in old_idx]
    kept_orders = {o["order_id"] for o in orders if o["order_id"] not in dropped_orders}
    joined = [r for r in silver if r["order_id"] in kept_orders]
    stats.update({
        "natural_labels_outside_valid_list": sum(
            1 for r in rows if r["order_status"] in {"reported shipping error", "return requested", "return picked up"}),
        "expected_status_silver_rows": len(silver),
        "expected_status_silver_warnings_valid_order_status": sum(
            1 for r in silver if r["order_status"] not in VALID_STATUS_LABELS),
        "warnings_valid_order_status_if_counted_on_all_rows": sum(
            1 for r in rows if r["order_status"] not in VALID_STATUS_LABELS),
        "expected_full_order_info_rows": len(joined),
        "expected_delivered_orders_rows": sum(r["order_status"] == "delivered" for r in joined),
        "expected_canceled_orders_rows": sum(r["order_status"] == "canceled" for r in joined),
    })
    return rows, stats


# ----------------------------------------------------------------------------
# 6. MAIN
# ----------------------------------------------------------------------------


def split_batches(rows: list[dict], batches: int, key=None) -> list[list[dict]]:
    if batches <= 1:
        return [rows]
    size = -(-len(rows) // batches)
    return [rows[i * size:(i + 1) * size] for i in range(batches)]


def parse_args(argv=None) -> Config:
    d = Config()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--orders", type=int, default=d.orders, help="number of order rows (default 10000)")
    p.add_argument("--customers", type=int, help="absolute number of customer CDC rows (overrides --customers-ratio)")
    p.add_argument("--statuses", type=int, help="absolute number of status rows (overrides --statuses-ratio)")
    p.add_argument("--customers-ratio", type=float, default=d.customers_ratio)
    p.add_argument("--statuses-ratio", type=float, default=d.statuses_ratio)
    p.add_argument("--batches", type=int, default=d.batches, help="split each entity into N files 00.json, 01.json, ...")
    p.add_argument("--days", type=int, default=d.days)
    p.add_argument("--cutoff-date", default=d.cutoff_date)
    p.add_argument("--insert-label", default=d.insert_label, help="operation value for new customers (NEW or INSERT)")
    p.add_argument("--fault-scale", type=float, default=1.0, help="multiply every faulty-record rate (0 = clean data)")
    p.add_argument("--seed", type=int, default=d.seed)
    p.add_argument("--out", default=d.out)
    a = p.parse_args(argv)

    cfg = Config(
        orders=a.orders, customers=a.customers, statuses=a.statuses,
        customers_ratio=a.customers_ratio, statuses_ratio=a.statuses_ratio,
        batches=max(1, a.batches), days=a.days, cutoff_date=a.cutoff_date,
        insert_label=a.insert_label, seed=a.seed, out=a.out,
    )
    for name in ("bad_notifications_rate", "old_order_timestamp_rate", "bad_status_label_rate",
                 "old_status_timestamp_rate", "null_operation_rate", "null_name_rate",
                 "bad_email_rate", "null_address_rate"):
        setattr(cfg, name, getattr(cfg, name) * a.fault_scale)
    return cfg


def main(argv=None) -> None:
    cfg = parse_args(argv)
    rng = random.Random(cfg.seed)
    n_orders, n_customers, n_statuses = resolve_counts(cfg)
    out = Path(cfg.out)
    t0 = time.time()
    print(f"Generating orders={n_orders:,} statuses={n_statuses:,} customer_cdc_rows={n_customers:,} -> {out}/")

    customers, customer_ids, c_stats = build_customers(cfg, rng, n_customers)
    orders, dropped_orders, o_stats = build_orders(cfg, rng, n_orders, customer_ids)
    status, s_stats = build_status(cfg, rng, orders, n_statuses, dropped_orders)

    # ---- write files
    for o in orders:
        o.pop("_true_ts")
    order_batch = split_batches(orders, cfg.batches)
    order_batch_of = {o["order_id"]: b for b, chunk in enumerate(order_batch) for o in chunk}
    status_batches: list[list[dict]] = [[] for _ in range(cfg.batches)]
    for r in status:
        status_batches[order_batch_of[r["order_id"]]].append(r)
    cust_batches: list[list[dict]] = [[] for _ in range(cfg.batches)]
    for r in customers:
        b = r.pop("_batch")
        r.pop("_kind"); r.pop("_fault", None)
        cust_batches[b].append(r)

    for b in range(cfg.batches):
        name = f"{b:02d}.json"
        write_jsonl(out / "orders" / name, order_batch[b])
        write_jsonl(out / "status" / name, status_batches[b])
        write_jsonl(out / "customers" / name, cust_batches[b])

    expected = {
        "config": {
            "orders": n_orders, "statuses": n_statuses, "customers_cdc_rows": n_customers,
            "batches": cfg.batches, "cutoff_date": cfg.cutoff_date, "days": cfg.days,
            "seed": cfg.seed, "insert_label": cfg.insert_label,
        },
        "orders": o_stats,
        "status": s_stats,
        "customers": c_stats,
        "notes": [
            "Counts are what the generator expects the pipelines from the README to produce.",
            "Warnings: orders.bad_notifications, status.expected_status_silver_warnings_valid_order_status.",
            "Dropped rows: orders.old_order_timestamp, status.old_status_timestamp, customers null_*/bad_email.",
        ],
    }
    (out / "_expected.json").write_text(json.dumps(expected, indent=2))

    print(f"Done in {time.time() - t0:.1f}s. Reference numbers written to {out}/_expected.json")
    for k, v in (("orders", o_stats), ("status", s_stats), ("customers", c_stats)):
        print(f"  {k:<10}", {x: y for x, y in v.items() if x == 'rows' or x.startswith(('bad', 'old', 'null'))})


if __name__ == "__main__":
    main()
