"""
generate_data.py — Synthetic data generator for Customer 360.

Produces CSV files that simulate realistic production scenarios:
  • Duplicates (same record arriving multiple times)
  • CDC events (INSERT / UPDATE / DELETE with op codes)
  • Out-of-order events (event_time < arrival_time)
  • Null / incomplete records
  • Growing volumes across batches

Run:
    python data/generator/generate_data.py --output_dir /tmp/c360_raw --batches 3

On Databricks, copy generated files to DBFS:
    dbutils.fs.cp("file:/tmp/c360_raw", "dbfs:/FileStore/customer_360/raw", recurse=True)
"""

import argparse
import csv
import os
import random
import uuid
from datetime import datetime, timedelta

random.seed(42)

# ──────────────────────────────────────
# HELPERS
# ──────────────────────────────────────

def rand_date(start: datetime, end: datetime) -> datetime:
    delta = end - start
    return start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))


def rand_email(name: str) -> str:
    domains = ["gmail.com", "yahoo.com", "hotmail.com", "outlook.com", "icloud.com"]
    return f"{name.lower().replace(' ', '.')}@{random.choice(domains)}"


def rand_phone() -> str:
    return f"+55{random.randint(10,99)}{random.randint(100000000,999999999)}"


STATES = ["SP", "RJ", "MG", "BA", "RS", "PR", "SC", "GO", "PE", "CE"]
CHANNELS = ["web", "mobile", "store", "call_center", "partner"]
EVENT_TYPES = ["page_view", "add_to_cart", "checkout_start",
               "purchase", "login", "logout", "search", "wishlist_add"]
PRODUCTS = [
    ("P001", "Smartphone X", "Electronics", 1299.00),
    ("P002", "Laptop Pro",   "Electronics", 3499.00),
    ("P003", "Headphones",   "Electronics",  299.00),
    ("P004", "Running Shoes","Apparel",       249.00),
    ("P005", "Backpack",     "Apparel",       149.00),
    ("P006", "Coffee Maker", "Home",          199.00),
    ("P007", "Blender",      "Home",          129.00),
    ("P008", "Book Bundle",  "Books",          79.00),
]
CAMPAIGNS = ["SUMMER24", "BLACKFRIDAY", "NEWYEAR25", "LOYALTY_Q1", "REACTIVATION"]


# ──────────────────────────────────────
# CUSTOMER GENERATOR
# ──────────────────────────────────────

FIRST_NAMES = ["Ana","Carlos","Fernanda","Lucas","Mariana","Paulo","Juliana",
               "Rafael","Camila","Bruno","Larissa","Gustavo","Patricia","Felipe"]
LAST_NAMES  = ["Silva","Santos","Oliveira","Costa","Pereira","Ferreira",
               "Lima","Carvalho","Alves","Nascimento","Souza","Rodrigues"]


def generate_customers(n: int, batch: int) -> list[dict]:
    """
    Batch 0 → fresh inserts.
    Batch 1 → mix of new + updates to existing + 1 delete.
    Batch 2 → more updates, some records arrive with nulls.
    """
    now = datetime.utcnow()
    base_start = datetime(2022, 1, 1)
    rows = []

    # Pre-generate stable customer IDs so updates reference the same ID
    id_pool = [f"C{str(i).zfill(6)}" for i in range(1, n + 1)]

    if batch == 0:
        for cid in id_pool:
            name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
            rows.append({
                "customer_id"  : cid,
                "name"         : name,
                "email"        : rand_email(name),
                "phone"        : rand_phone(),
                "state"        : random.choice(STATES),
                "segment"      : random.choice(["premium","standard","basic"]),
                "created_at"   : rand_date(base_start, now).isoformat(),
                "updated_at"   : rand_date(base_start, now).isoformat(),
                "op"           : "I",
                "_ingested_at" : now.isoformat(),
                "_batch"       : batch,
            })
        # Inject a duplicate — same record arriving twice
        dup = dict(rows[0])
        dup["_ingested_at"] = now.isoformat()
        rows.append(dup)

    elif batch == 1:
        # Update ~30 % of existing customers
        update_ids = random.sample(id_pool, k=max(1, n // 3))
        for cid in update_ids:
            name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
            rows.append({
                "customer_id"  : cid,
                "name"         : name,
                "email"        : rand_email(name),
                "phone"        : rand_phone(),
                "state"        : random.choice(STATES),
                "segment"      : random.choice(["premium","standard","basic","vip"]),
                "created_at"   : rand_date(base_start, now).isoformat(),
                "updated_at"   : now.isoformat(),
                "op"           : "U",
                "_ingested_at" : now.isoformat(),
                "_batch"       : batch,
            })
        # One logical delete
        rows.append({
            "customer_id"  : id_pool[-1],
            "name"         : None,
            "email"        : None,
            "phone"        : None,
            "state"        : None,
            "segment"      : None,
            "created_at"   : None,
            "updated_at"   : now.isoformat(),
            "op"           : "D",
            "_ingested_at" : now.isoformat(),
            "_batch"       : batch,
        })
        # New customers in batch 1
        for i in range(n + 1, n + 11):
            cid = f"C{str(i).zfill(6)}"
            name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
            rows.append({
                "customer_id"  : cid,
                "name"         : name,
                "email"        : rand_email(name),
                "phone"        : rand_phone(),
                "state"        : random.choice(STATES),
                "segment"      : "standard",
                "created_at"   : now.isoformat(),
                "updated_at"   : now.isoformat(),
                "op"           : "I",
                "_ingested_at" : now.isoformat(),
                "_batch"       : batch,
            })

    elif batch == 2:
        # Records with null email (incomplete)
        for cid in random.sample(id_pool, k=5):
            name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
            rows.append({
                "customer_id"  : cid,
                "name"         : name,
                "email"        : None,       # intentionally null
                "phone"        : rand_phone(),
                "state"        : random.choice(STATES),
                "segment"      : random.choice(["premium","vip"]),
                "created_at"   : rand_date(base_start, now).isoformat(),
                "updated_at"   : now.isoformat(),
                "op"           : "U",
                "_ingested_at" : now.isoformat(),
                "_batch"       : batch,
            })

    return rows


# ──────────────────────────────────────
# ORDER GENERATOR
# ──────────────────────────────────────

def generate_orders(customer_ids: list[str], n: int, batch: int) -> list[dict]:
    now = datetime.utcnow()
    start = datetime(2023, 1, 1)
    rows = []

    for _ in range(n):
        product = random.choice(PRODUCTS)
        qty = random.randint(1, 5)
        order_date = rand_date(start, now)
        rows.append({
            "order_id"    : str(uuid.uuid4()),
            "customer_id" : random.choice(customer_ids),
            "product_id"  : product[0],
            "product_name": product[1],
            "category"    : product[2],
            "unit_price"  : product[3],
            "quantity"    : qty,
            "total_amount": round(product[3] * qty, 2),
            "channel"     : random.choice(CHANNELS),
            "status"      : random.choice(["completed","cancelled","returned","pending"]),
            "order_date"  : order_date.date().isoformat(),
            "op"          : "I",
            "_ingested_at": now.isoformat(),
            "_batch"      : batch,
        })

    if batch > 0:
        # Duplicate order IDs (same order arriving again — dedup must handle)
        dup = dict(rows[0])
        dup["_ingested_at"] = now.isoformat()
        rows.append(dup)

    return rows


# ──────────────────────────────────────
# EVENT GENERATOR
# ──────────────────────────────────────

def generate_events(customer_ids: list[str], n: int, batch: int) -> list[dict]:
    now = datetime.utcnow()
    start = datetime(2024, 1, 1)
    rows = []

    for _ in range(n):
        event_ts = rand_date(start, now)
        rows.append({
            "event_id"        : str(uuid.uuid4()),
            "customer_id"     : random.choice(customer_ids),
            "session_id"      : str(uuid.uuid4()),
            "event_type"      : random.choice(EVENT_TYPES),
            "channel"         : random.choice(CHANNELS),
            "page"            : random.choice(["/home","/product","/cart","/checkout","/account"]),
            "product_id"      : random.choice([p[0] for p in PRODUCTS] + [None]),
            "event_timestamp" : event_ts.isoformat(),
            "server_timestamp": (event_ts + timedelta(seconds=random.randint(0, 300))).isoformat(),
            "device"          : random.choice(["desktop","mobile","tablet"]),
            "op"              : "I",
            "_ingested_at"    : now.isoformat(),
            "_batch"          : batch,
        })

    # Out-of-order events: event_timestamp far in the past relative to server_timestamp
    for _ in range(max(1, n // 20)):
        event_ts = now - timedelta(days=random.randint(3, 10))
        rows.append({
            "event_id"        : str(uuid.uuid4()),
            "customer_id"     : random.choice(customer_ids),
            "session_id"      : str(uuid.uuid4()),
            "event_type"      : "page_view",
            "channel"         : "web",
            "page"            : "/home",
            "product_id"      : None,
            "event_timestamp" : event_ts.isoformat(),
            "server_timestamp": now.isoformat(),  # arrived now but event is old
            "device"          : "mobile",
            "op"              : "I",
            "_ingested_at"    : now.isoformat(),
            "_batch"          : batch,
        })

    return rows


# ──────────────────────────────────────
# MARKETING GENERATOR
# ──────────────────────────────────────

def generate_marketing(customer_ids: list[str], n: int, batch: int) -> list[dict]:
    now = datetime.utcnow()
    start = datetime(2023, 6, 1)
    rows = []

    for _ in range(n):
        sent_at = rand_date(start, now)
        opened  = random.random() < 0.35
        clicked = opened and random.random() < 0.40
        converted = clicked and random.random() < 0.20
        rows.append({
            "interaction_id"  : str(uuid.uuid4()),
            "customer_id"     : random.choice(customer_ids),
            "campaign_id"     : random.choice(CAMPAIGNS),
            "channel"         : random.choice(["email","sms","push","display"]),
            "sent_at"         : sent_at.isoformat(),
            "opened_at"       : (sent_at + timedelta(hours=random.randint(1,24))).isoformat() if opened else None,
            "clicked_at"      : (sent_at + timedelta(hours=random.randint(1,48))).isoformat() if clicked else None,
            "converted_at"    : (sent_at + timedelta(hours=random.randint(1,72))).isoformat() if converted else None,
            "revenue_attributed": round(random.uniform(50, 500), 2) if converted else None,
            "op"              : "I",
            "_ingested_at"    : now.isoformat(),
            "_batch"          : batch,
        })

    return rows


# ──────────────────────────────────────
# WRITER
# ──────────────────────────────────────

def write_csv(rows: list[dict], path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"  ✔ {path}  ({len(rows)} rows)")


# ──────────────────────────────────────
# MAIN
# ──────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Generate synthetic Customer 360 data")
    parser.add_argument("--output_dir", default="/tmp/c360_raw")
    parser.add_argument("--customers",  type=int, default=200)
    parser.add_argument("--orders",     type=int, default=500)
    parser.add_argument("--events",     type=int, default=1000)
    parser.add_argument("--marketing",  type=int, default=300)
    parser.add_argument("--batches",    type=int, default=3)
    args = parser.parse_args()

    customer_ids = [f"C{str(i).zfill(6)}" for i in range(1, args.customers + 1)]

    for b in range(args.batches):
        print(f"\n─── Batch {b} ───────────────────────────────")
        base = f"{args.output_dir}/batch_{b}"

        customers  = generate_customers(args.customers, b)
        orders     = generate_orders(customer_ids, args.orders, b)
        events     = generate_events(customer_ids, args.events, b)
        marketing  = generate_marketing(customer_ids, args.marketing, b)

        write_csv(customers,  f"{base}/customers/customers.csv")
        write_csv(orders,     f"{base}/orders/orders.csv")
        write_csv(events,     f"{base}/events/events.csv")
        write_csv(marketing,  f"{base}/marketing/marketing.csv")

    print("\n✅ Data generation complete.")
    print(f"   Upload to DBFS with:")
    print(f"   dbutils.fs.cp('file:{args.output_dir}', 'dbfs:/FileStore/customer_360/raw', recurse=True)")


if __name__ == "__main__":
    main()
