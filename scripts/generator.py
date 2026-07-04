"""
generator.py

Simulates one day of ecommerce activity by writing date-partitioned CSV files
to data/raw/{table}/{YYYY-MM-DD}/{table}.csv — the exact structure that
ingest_to_snowflake.py expects. Run this before the ingest step each day.

Reads existing product_ids and customer_ids from Snowflake RAW so that FK
references across days are always valid.

Usage:
    python scripts/generator.py                      # generates yesterday's data
    python scripts/generator.py --date 2025-06-15   # specific date
    python scripts/generator.py --orders 1000        # override order volume
"""

import argparse
import logging
import random
import time
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path

import os

import pandas as pd
import snowflake.connector
from dotenv import load_dotenv
from faker import Faker

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

_repo_root = Path(__file__).resolve().parent.parent
DATA_ROOT = _repo_root / "data"

fake = Faker("en_US")
Faker.seed(0)  # reproducible names/emails within a session; removed per-call seeds

logging.basicConfig(
    format="%(asctime)s %(levelname)-5s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    level=logging.INFO,
)
log = logging.getLogger(__name__)

# Accepted values that must pass dbt staging tests
STATES = ["Florida", "California", "New York", "Texas", "Colorado", "Washington", "Illinois", "Georgia"]

STATE_CITIES = {
    "Florida": ["Miami", "Orlando", "Tampa", "Jacksonville", "Fort Lauderdale"],
    "California": ["Los Angeles", "San Francisco", "San Diego", "Sacramento", "San Jose"],
    "New York": ["New York City", "Buffalo", "Albany", "Rochester", "Syracuse"],
    "Texas": ["Houston", "Austin", "Dallas", "San Antonio", "Fort Worth"],
    "Colorado": ["Denver", "Colorado Springs", "Boulder", "Fort Collins", "Aurora"],
    "Washington": ["Seattle", "Spokane", "Tacoma", "Bellevue", "Olympia"],
    "Illinois": ["Chicago", "Springfield", "Rockford", "Peoria", "Naperville"],
    "Georgia": ["Atlanta", "Savannah", "Augusta", "Columbus", "Macon"],
}

CATEGORIES = [
    "Electronics", "Clothing", "Home & Garden", "Beauty", "Sports",
    "Toys", "Automotive", "Books", "Food & Grocery", "Office Supplies",
]

BRANDS = [
    "AuraTech", "NovaBrand", "PeakLine", "UrbanCraft", "StellarGoods",
    "BlueCrest", "IronLeaf", "ZenCore", "PrimeEdge", "OakField",
]

PRODUCT_NAMES_BY_CATEGORY = {
    "Electronics": ["Wireless Earbuds", "Smart Watch", "USB-C Hub", "Portable Charger", "Webcam", "LED Desk Lamp", "Bluetooth Speaker", "Gaming Mouse"],
    "Clothing": ["Hoodie", "Slim Fit Jeans", "Running Shorts", "Polo Shirt", "Puffer Jacket", "Yoga Pants", "Crew Neck Sweater", "Chino Pants"],
    "Home & Garden": ["Throw Pillow Set", "Succulent Planter", "Scented Candle", "Bamboo Cutting Board", "Cast Iron Skillet", "Wall Clock", "Storage Basket"],
    "Beauty": ["Face Serum", "Moisturizer SPF 30", "Lip Balm Set", "Eye Cream", "Vitamin C Toner", "Hair Mask", "Nail Polish Set"],
    "Sports": ["Resistance Bands", "Yoga Mat", "Foam Roller", "Jump Rope", "Water Bottle", "Gym Gloves", "Knee Sleeve"],
    "Toys": ["Building Blocks Set", "Remote Control Car", "Puzzle 1000pc", "Action Figure", "Board Game", "Stuffed Animal", "Play-Doh Kit"],
    "Automotive": ["Car Phone Mount", "Seat Organizer", "Microfiber Cloth Kit", "Tire Pressure Gauge", "Dash Cam", "Jump Starter Pack"],
    "Books": ["Python for Data Science", "The Lean Startup", "Atomic Habits", "Deep Work", "The Pragmatic Programmer", "Clean Code"],
    "Food & Grocery": ["Organic Protein Bar", "Cold Brew Coffee", "Oat Milk Pack", "Mixed Nuts 1lb", "Green Tea Bags", "Dark Chocolate Bar"],
    "Office Supplies": ["Mechanical Pencil Set", "Sticky Notes Pack", "Desk Organizer", "Stapler", "Label Maker", "Whiteboard Markers"],
}

ORDER_STATUSES = ["pending", "processing", "shipped", "delivered", "cancelled", "returned"]
ORDER_STATUS_WEIGHTS = [0.05, 0.10, 0.20, 0.55, 0.07, 0.03]

# Introduce realistic raw-layer messiness that staging models normalise
RAW_STATUS_VARIANTS = {
    "pending": ["pending", "Pending", "PENDING"],
    "processing": ["processing", "Processing", "PROCESSING"],
    "shipped": ["shipped", "shiped", "Shipped", "SHIPPED"],
    "delivered": ["delivered", "deliverd", "Delivered", "DELIVERED"],
    "cancelled": ["cancelled", "canceled", "Cancelled"],
    "returned": ["returned", "Returned", "RETURNED"],
}

CHANNELS = ["web", "mobile", "in-store", "phone"]
CHANNEL_WEIGHTS = [0.45, 0.30, 0.15, 0.10]

RAW_CHANNEL_VARIANTS = {
    "web": ["web", "Web", "WEB"],
    "mobile": ["mobile", "Mobile", "MOBILE"],
    "in-store": ["in-store", "In-Store", "In Store"],
    "phone": ["phone", "Phone", "PHONE"],
}

PAYMENT_TYPES = ["Credit Card", "Debit Card", "PayPal", "Cash", "Bank Transfer"]
PAYMENT_TYPE_WEIGHTS = [0.40, 0.25, 0.20, 0.08, 0.07]

PAYMENT_STATUSES = ["Success", "Failed", "Pending"]
PAYMENT_STATUS_WEIGHTS = [0.88, 0.07, 0.05]

# Messy payment type variants that stg_payments normalises
RAW_PAYMENT_TYPE_VARIANTS = {
    "Credit Card": ["Credit Card", "credit_card", "CreditCard", "CreDt Card", "CREDIT CARD"],
    "Debit Card": ["Debit Card", "DEBITCARD", "DEBT CARD", "debit card"],
    "PayPal": ["PayPal", "PAY PAL", "PAYPALL", "paypal"],
    "Cash": ["Cash", "CAS", "cash", "CASH"],
    "Bank Transfer": ["Bank Transfer", "BANKTRANSFER", "BANK TRANSFR", "bank transfer"],
}

RAW_PAYMENT_STATUS_VARIANTS = {
    "Success": ["Success", "SUCCESS", "succes", "success"],
    "Failed": ["Failed", "FAILED", "failed"],
    "Pending": ["Pending", "PENDING", "pending"],
}

DATE_FORMATS = [
    "%Y-%m-%d",       # ISO 8601 — most common in raw
    "%m/%d/%Y",
    "%d-%m-%Y",
    "%d %b %Y",       # 15 Jun 2025
    "%d %B %Y",       # 15 June 2025
    "%Y/%m/%d",
]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _uid() -> str:
    return str(uuid.uuid4())


def _hex32() -> str:
    return uuid.uuid4().hex  # 32-char lowercase hex, matches ^[a-f0-9]{32}$


def _fmt_date(d: date) -> str:
    """Pick a random date format to simulate messy raw data."""
    fmt = random.choice(DATE_FORMATS)
    return d.strftime(fmt)


def _maybe_none(value, null_prob: float = 0.10):
    """Return None with null_prob probability, else value."""
    return None if random.random() < null_prob else value


def _jitter_price(price: float, pct: float = 0.05) -> float:
    """Apply ±pct jitter to a price."""
    return round(price * random.uniform(1 - pct, 1 + pct), 2)


# ---------------------------------------------------------------------------
# Read existing IDs from local CSVs
# ---------------------------------------------------------------------------

def fetch_existing_ids(table: str, id_col: str) -> list[str]:
    """Return all IDs for a reference table.

    Tries local CSVs first (fast, works locally). Falls back to Snowflake RAW
    when running in Docker/Airflow where historical partitions aren't on disk —
    this is what keeps FK references valid across days.
    """
    table_dir = DATA_ROOT / table
    ids: list[str] = []

    if table_dir.exists():
        for csv_path in sorted(table_dir.glob(f"*/{table}.csv")):
            try:
                df = pd.read_csv(csv_path, usecols=[id_col])
                ids.extend(df[id_col].dropna().astype(str).tolist())
            except Exception as e:
                log.warning("Could not read %s: %s", csv_path, e)

    if ids:
        log.info("Fetched %s existing %s from local CSVs", f"{len(ids):,}", f"{table}.{id_col}")
        return ids

    log.info("No local CSVs for %s — querying Snowflake RAW", table)
    return _fetch_ids_from_snowflake(table, id_col)


def _fetch_ids_from_snowflake(table: str, id_col: str) -> list[str]:
    """Query Snowflake RAW for all distinct IDs in a reference table."""
    load_dotenv(_repo_root / ".env")
    required = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD", "SNOWFLAKE_DATABASE"]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        log.warning("Missing Snowflake env vars %s — starting with empty %s pool", missing, table)
        return []

    raw_table = f"{table.upper()}_RAW"
    col = id_col.upper()
    try:
        conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            role=os.environ.get("SNOWFLAKE_ROLE", "SYSADMIN"),
            warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
            database=os.environ["SNOWFLAKE_DATABASE"],
            schema="RAW",
        )
        with conn.cursor() as cur:
            cur.execute(f'SELECT DISTINCT "{col}" FROM RAW."{raw_table}" WHERE "{col}" IS NOT NULL')
            ids = [str(row[0]) for row in cur.fetchall()]
        conn.close()
        log.info("Fetched %s existing %s from Snowflake", f"{len(ids):,}", f"{table}.{id_col}")
        return ids
    except Exception as e:
        log.warning("Snowflake query failed for %s: %s — starting with empty pool", table, e)
        return []


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------

def generate_products(n: int) -> list[dict]:
    rows = []
    for _ in range(n):
        category = random.choice(CATEGORIES)
        name_base = random.choice(PRODUCT_NAMES_BY_CATEGORY[category])
        price = round(random.uniform(5.99, 499.99), 2)
        cost = round(price * random.uniform(0.30, 0.72), 2)
        rows.append({
            "product_id": _uid(),
            "product_name": f"{random.choice(BRANDS)} {name_base}",
            "category": category,
            "sku": _maybe_none(f"SKU-{random.randint(10000, 99999)}", null_prob=0.04),
            "price": price,
            "cost": _maybe_none(cost, null_prob=0.05),
            "stock_qty": random.randint(0, 500),
            "brand": _maybe_none(random.choice(BRANDS), null_prob=0.08),
            "weight_kg": _maybe_none(round(random.uniform(0.1, 20.0), 2), null_prob=0.15),
            "avg_rating": _maybe_none(round(random.uniform(1.0, 5.0), 1), null_prob=0.20),
        })
    return rows


def generate_customers(n: int, run_date: date) -> list[dict]:
    rows = []
    for _ in range(n):
        state = random.choice(STATES)
        city = random.choice(STATE_CITIES[state])
        first = fake.first_name()
        last = fake.last_name()
        rows.append({
            "customer_id": _uid(),
            "first_name": first.capitalize(),
            "last_name": last.capitalize(),
            "email": f"{first.lower()}.{last.lower()}{random.randint(1,999)}@{fake.free_email_domain()}",
            "phone": _maybe_none(fake.phone_number(), null_prob=0.12),
            "city": city,
            "state": state,
            "zip_code": fake.zipcode(),
            "signup_date": _fmt_date(run_date),
            "age": _maybe_none(random.randint(18, 80), null_prob=0.10),
        })
    return rows


def generate_orders(customer_ids: list[str], run_date: date, n: int) -> list[dict]:
    rows = []
    for _ in range(n):
        status_key = random.choices(ORDER_STATUSES, weights=ORDER_STATUS_WEIGHTS)[0]
        channel_key = random.choices(CHANNELS, weights=CHANNEL_WEIGHTS)[0]

        order_date = run_date

        # Ship/delivery dates only make sense for certain statuses
        ship_date = None
        delivery_date = None
        if status_key in ("shipped", "delivered", "returned"):
            ship_date = order_date + timedelta(days=random.randint(1, 5))
        if status_key in ("delivered", "returned"):
            delivery_date = ship_date + timedelta(days=random.randint(1, 7))

        discount_amount = _maybe_none(round(random.uniform(1.0, 50.0), 2), null_prob=0.65)

        rows.append({
            "order_id": _uid(),
            "customer_id": random.choice(customer_ids),
            "order_date": _fmt_date(order_date),
            "ship_date": _fmt_date(ship_date) if ship_date else None,
            "delivery_date": _fmt_date(delivery_date) if delivery_date else None,
            "status": random.choice(RAW_STATUS_VARIANTS[status_key]),
            "channel": random.choice(RAW_CHANNEL_VARIANTS[channel_key]),
            "discount_amount": discount_amount,
            # order_total is filled in after order_items are generated
            "order_total": None,
        })
    return rows


def generate_order_items(orders: list[dict], product_catalog: list[dict]) -> list[dict]:
    """
    Generate 2–6 line items per order and back-fill order_total on each order dict.
    product_catalog is a list of dicts with product_id and price keys.
    """
    rows = []
    # Build a fast price lookup
    price_by_id = {p["product_id"]: p["price"] for p in product_catalog}
    product_ids = list(price_by_id.keys())

    for order in orders:
        n_items = random.randint(2, 6)
        gross_total = 0.0
        for line_num in range(1, n_items + 1):
            pid = random.choice(product_ids)
            base_price = price_by_id[pid]
            unit_price = _jitter_price(base_price)
            quantity = random.randint(1, 10)
            gross = round(unit_price * quantity, 2)
            line_discount = _maybe_none(
                round(gross * random.uniform(0.01, 0.30), 2), null_prob=0.60
            )
            net = round(gross - (line_discount or 0.0), 2)
            gross_total += net
            rows.append({
                "order_id": order["order_id"],
                "line_item": line_num,
                "product_id": pid,
                "quantity": quantity,
                "unit_price": unit_price,
                "line_discount": line_discount,
            })

        # Back-fill order_total: sum of net line totals minus any order-level discount
        order_discount = order.get("discount_amount") or 0.0
        order["order_total"] = round(max(gross_total - order_discount, 0.0), 2)

    return rows


def generate_payments(orders: list[dict]) -> list[dict]:
    rows = []
    for order in orders:
        ptype_key = random.choices(PAYMENT_TYPES, weights=PAYMENT_TYPE_WEIGHTS)[0]
        pstatus_key = random.choices(PAYMENT_STATUSES, weights=PAYMENT_STATUS_WEIGHTS)[0]

        order_date_str = order["order_date"]
        # Payment date = order date or +1 day; keep same raw format as order_date
        try:
            for fmt in DATE_FORMATS:
                try:
                    parsed = datetime.strptime(order_date_str, fmt).date()
                    break
                except ValueError:
                    continue
            pay_date = parsed + timedelta(days=random.randint(0, 1))
        except Exception:
            pay_date = date.today()

        rows.append({
            "payment_id": _hex32(),
            "order_id": order["order_id"],
            "payment_type": random.choice(RAW_PAYMENT_TYPE_VARIANTS[ptype_key]),
            "amount": order["order_total"],
            "currency": random.choice(["USD", "Usd", "US Dollar", "$"]),  # stg normalises to USD
            "payment_status": random.choice(RAW_PAYMENT_STATUS_VARIANTS[pstatus_key]),
            "transaction_ref": f"TXN{random.randint(100000, 999999)}",
            "payment_date": _fmt_date(pay_date),
        })
    return rows


def generate_reviews(orders: list[dict], run_date: date, review_rate: float = 0.35) -> list[dict]:
    rows = []
    reviewed_orders = [o for o in orders if random.random() < review_rate]
    for order in reviewed_orders:
        rating = random.choices([1, 2, 3, 4, 5], weights=[0.05, 0.08, 0.12, 0.30, 0.45])[0]
        review_date = run_date + timedelta(days=random.randint(3, 14))
        rows.append({
            "review_id": _uid(),
            "order_id": order["order_id"],
            "rating": rating,
            "comment": _maybe_none(fake.sentence(nb_words=random.randint(6, 20)), null_prob=0.25),
            "helpful_votes": _maybe_none(random.randint(0, 50), null_prob=0.30),
            "verified_purchase": random.choice(["true", "false", "1", "0", "yes", "no", "TRUE", "FALSE"]),
            "review_date": _fmt_date(review_date),
        })
    return rows


# ---------------------------------------------------------------------------
# CSV writer
# ---------------------------------------------------------------------------

def write_csv(rows: list[dict], table: str, date_str: str) -> int:
    if not rows:
        log.info("Skipping %s — 0 rows generated", table)
        return 0
    out_dir = DATA_ROOT / table / date_str
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{table}.csv"
    pd.DataFrame(rows).to_csv(out_path, index=False)
    log.info("Wrote %6s rows → %s", f"{len(rows):,}", out_path.relative_to(_repo_root))
    return len(rows)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Generate daily ecommerce CSV data")
    parser.add_argument(
        "--date",
        default=str(date.today() - timedelta(days=1)),
        help="Simulation date YYYY-MM-DD (default: yesterday)",
    )
    parser.add_argument(
        "--orders",
        type=int,
        default=None,
        help="Number of orders to generate (default: random 800–1200)",
    )
    args = parser.parse_args()

    run_date = date.fromisoformat(args.date)
    n_orders = args.orders or random.randint(800, 1200)
    date_str = args.date

    log.info("Run date: %s | Target orders: %s", date_str, f"{n_orders:,}")

    t0 = time.time()

    # ------------------------------------------------------------------
    # 1. Fetch existing IDs from local CSVs so FKs stay valid across days
    # ------------------------------------------------------------------
    existing_product_ids = fetch_existing_ids("products", "product_id")
    existing_customer_ids = fetch_existing_ids("customers", "customer_id")

    # ------------------------------------------------------------------
    # 2. Generate reference additions first so their IDs join the pool
    # ------------------------------------------------------------------
    n_new_products = random.randint(5, 15)
    n_new_customers = random.randint(50, 100)

    new_products = generate_products(n_new_products)
    new_customers = generate_customers(n_new_customers, run_date)

    write_csv(new_products, "products", date_str)
    write_csv(new_customers, "customers", date_str)

    # Merge new IDs into existing pools
    all_product_ids = existing_product_ids + [p["product_id"] for p in new_products]
    all_customer_ids = existing_customer_ids + [c["customer_id"] for c in new_customers]

    # Build product catalog (id + price) — existing Snowflake rows need price too.
    # For existing products we don't have price in memory, so generate a plausible price.
    # New products carry their price; existing ones get a stand-in price used only for
    # unit_price jitter (staging models don't enforce that unit_price == product.price).
    existing_catalog = [
        {"product_id": pid, "price": round(random.uniform(5.99, 499.99), 2)}
        for pid in existing_product_ids
    ]
    full_catalog = existing_catalog + new_products

    if not all_customer_ids:
        log.warning("No customer IDs available — generating 200 bootstrap customers")
        bootstrap = generate_customers(200, run_date)
        new_customers.extend(bootstrap)
        all_customer_ids = [c["customer_id"] for c in new_customers]
        # Re-write customers CSV with bootstrap rows included
        write_csv(new_customers, "customers", date_str)

    # ------------------------------------------------------------------
    # 3. Generate transactional data
    # ------------------------------------------------------------------
    orders = generate_orders(all_customer_ids, run_date, n_orders)
    order_items = generate_order_items(orders, full_catalog)  # also fills order_total
    payments = generate_payments(orders)
    reviews = generate_reviews(orders, run_date)

    write_csv(orders, "orders", date_str)
    write_csv(order_items, "order_items", date_str)
    write_csv(payments, "payments", date_str)
    write_csv(reviews, "reviews", date_str)

    elapsed = time.time() - t0
    log.info("Done in %.1fs", elapsed)


if __name__ == "__main__":
    main()
