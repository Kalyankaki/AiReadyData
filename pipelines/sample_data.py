"""Generate a realistic sample dataset for demos + tests.

Writes to ``data/sample_source.sqlite`` by default. The same schema is
emitted in ``pipelines/sample_data.sql`` so it can be loaded into Postgres
for the docker-compose ``mock-source`` service.
"""
from __future__ import annotations

import argparse
import logging
import random
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Tuple

log = logging.getLogger(__name__)


SCHEMA_SQL = [
    """
    CREATE TABLE IF NOT EXISTS customers (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        email TEXT NOT NULL,
        phone TEXT,
        ssn TEXT,
        address TEXT,
        created_at TIMESTAMP NOT NULL,
        updated_at TIMESTAMP NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS products (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        description TEXT,
        price REAL NOT NULL,
        category TEXT,
        stock_qty INTEGER NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS orders (
        id INTEGER PRIMARY KEY,
        customer_id INTEGER NOT NULL,
        product_id INTEGER NOT NULL,
        amount REAL NOT NULL,
        status TEXT NOT NULL,
        order_date TIMESTAMP NOT NULL,
        updated_at TIMESTAMP NOT NULL,
        FOREIGN KEY (customer_id) REFERENCES customers(id),
        FOREIGN KEY (product_id) REFERENCES products(id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS transactions (
        id INTEGER PRIMARY KEY,
        order_id INTEGER NOT NULL,
        amount REAL NOT NULL,
        currency TEXT NOT NULL,
        type TEXT NOT NULL,
        processed_at TIMESTAMP NOT NULL,
        FOREIGN KEY (order_id) REFERENCES orders(id)
    )
    """,
]


FIRST_NAMES = ["Alice", "Bob", "Carol", "David", "Emma", "Frank", "Grace", "Henry", "Ivy", "Jack"]
LAST_NAMES = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Rodriguez", "Martinez"]
CATEGORIES = ["Electronics", "Books", "Clothing", "Home", "Sports", "Toys", "Grocery"]
STATUSES = ["pending", "processing", "shipped", "delivered", "cancelled"]
CURRENCIES = ["USD", "EUR", "GBP", "JPY"]
TX_TYPES = ["charge", "refund", "partial_refund"]


def _customer(i: int, now: datetime) -> Tuple:
    fn = random.choice(FIRST_NAMES)
    ln = random.choice(LAST_NAMES)
    name = f"{fn} {ln}"
    email = f"{fn.lower()}.{ln.lower()}{i}@example.com"
    phone = f"+1-{random.randint(200, 999)}-{random.randint(100, 999)}-{random.randint(1000, 9999)}"
    ssn = f"{random.randint(100, 999)}-{random.randint(10, 99)}-{random.randint(1000, 9999)}"
    addr = f"{random.randint(1, 9999)} Main St, City {i % 100}"
    created = now - timedelta(days=random.randint(30, 720))
    updated = created + timedelta(days=random.randint(0, 30))
    return (i, name, email, phone, ssn, addr, created.isoformat(), updated.isoformat())


def _product(i: int) -> Tuple:
    name = f"Product {i:04d}"
    desc = f"This is product {i:04d} — high quality, great value."
    price = round(random.uniform(5, 500), 2)
    cat = random.choice(CATEGORIES)
    stock = random.randint(0, 1000)
    return (i, name, desc, price, cat, stock)


def _order(i: int, n_cust: int, n_prod: int, now: datetime) -> Tuple:
    cust = random.randint(1, n_cust)
    prod = random.randint(1, n_prod)
    amt = round(random.uniform(5, 2000), 2)
    status = random.choice(STATUSES)
    order_date = now - timedelta(days=random.randint(0, 365))
    updated = order_date + timedelta(hours=random.randint(1, 72))
    return (i, cust, prod, amt, status, order_date.isoformat(), updated.isoformat())


def _transaction(i: int, n_orders: int, now: datetime) -> Tuple:
    order_id = random.randint(1, n_orders)
    amt = round(random.uniform(1, 2000), 2)
    curr = random.choice(CURRENCIES)
    ttype = random.choice(TX_TYPES)
    processed = now - timedelta(days=random.randint(0, 365))
    return (i, order_id, amt, curr, ttype, processed.isoformat())


def seed_sqlite(
    path: Path,
    n_customers: int = 10_000,
    n_products: int = 500,
    n_orders: int = 50_000,
    n_transactions: int = 200_000,
    seed: int = 42,
) -> Path:
    """Populate a SQLite database with realistic sample data."""
    random.seed(seed)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()
    conn = sqlite3.connect(path)
    cur = conn.cursor()
    for stmt in SCHEMA_SQL:
        cur.execute(stmt)
    now = datetime.utcnow()

    log.info("Seeding %d customers", n_customers)
    cur.executemany(
        "INSERT INTO customers VALUES (?,?,?,?,?,?,?,?)",
        [_customer(i, now) for i in range(1, n_customers + 1)],
    )
    log.info("Seeding %d products", n_products)
    cur.executemany(
        "INSERT INTO products VALUES (?,?,?,?,?,?)",
        [_product(i) for i in range(1, n_products + 1)],
    )
    log.info("Seeding %d orders", n_orders)
    cur.executemany(
        "INSERT INTO orders VALUES (?,?,?,?,?,?,?)",
        [_order(i, n_customers, n_products, now) for i in range(1, n_orders + 1)],
    )
    log.info("Seeding %d transactions", n_transactions)
    cur.executemany(
        "INSERT INTO transactions VALUES (?,?,?,?,?,?)",
        [_transaction(i, n_orders, now) for i in range(1, n_transactions + 1)],
    )
    conn.commit()
    conn.close()
    log.info("Seed complete: %s", path)
    return path


def main(argv: List[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser("aireadydata-seed")
    parser.add_argument("--output", default="data/sample_source.sqlite")
    parser.add_argument("--customers", type=int, default=10_000)
    parser.add_argument("--products", type=int, default=500)
    parser.add_argument("--orders", type=int, default=50_000)
    parser.add_argument("--transactions", type=int, default=200_000)
    parser.add_argument("--small", action="store_true", help="Use smaller counts for CI/tests")
    args = parser.parse_args(argv)
    if args.small:
        args.customers, args.products, args.orders, args.transactions = 200, 50, 500, 1000
    seed_sqlite(
        Path(args.output),
        n_customers=args.customers,
        n_products=args.products,
        n_orders=args.orders,
        n_transactions=args.transactions,
    )
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
