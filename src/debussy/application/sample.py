"""A database to try Debussy with: a small shop, in a SQLite file."""

import datetime as dt
import sqlite3
from contextlib import closing
from pathlib import Path

from debussy.application.errors import ApplicationError

#: The orders go from this many days before the day it is created to as many after, so a
#: run of any day near it has rows.
DAYS_AROUND = 30
_ORDERS_A_DAY = 4
_TABLES = """
CREATE TABLE customers (
  customer_id INTEGER PRIMARY KEY, name VARCHAR(100) NOT NULL, city VARCHAR(50)
);
CREATE TABLE products (
  product_id INTEGER PRIMARY KEY, name VARCHAR(100) NOT NULL, category VARCHAR(50),
  price DECIMAL(10, 2) NOT NULL
);
CREATE TABLE orders (
  order_id INTEGER PRIMARY KEY,
  customer_id INTEGER NOT NULL REFERENCES customers (customer_id),
  status VARCHAR(20) NOT NULL, ordered_at TIMESTAMP NOT NULL
);
CREATE TABLE order_items (
  order_item_id INTEGER PRIMARY KEY,
  order_id INTEGER NOT NULL REFERENCES orders (order_id),
  product_id INTEGER NOT NULL REFERENCES products (product_id),
  quantity INTEGER NOT NULL
);
"""
_CUSTOMERS = (
    *(("Ana Lima", "Recife"), ("Bruno Costa", "Porto"), ("Chloe Martin", "Lyon")),
    *(("David Smith", "Leeds"), ("Elena Rossi", "Turin"), ("Felix Braun", "Bremen")),
    *(("Grace Lee", "Seoul"), ("Hugo Silva", "Curitiba")),
)
_PRODUCTS = (
    *(("Notebook", "Paper", 4.5), ("Sketchbook", "Paper", 12.9)),
    *(("Fountain pen", "Writing", 35.0), ("Pencil set", "Writing", 8.25)),
    *(("Desk lamp", "Office", 42.0), ("Backpack", "Bags", 59.9)),
)
_STATUSES = ("paid", "shipped", "delivered", "paid", "cancelled")


def create_sample_database(path: Path, today: dt.date | None = None) -> None:
    """Write the SQLite database ``path``, with customers, products, orders and items.

    The rows are the same every time, except for the dates, which are around ``today``
    (UTC). It does not touch a file that exists.
    """
    if path.exists():
        raise ApplicationError(f"{path} exists: give another name to the database")
    path.parent.mkdir(parents=True, exist_ok=True)
    first = (today or dt.datetime.now(dt.UTC).date()) - dt.timedelta(days=DAYS_AROUND)
    orders, items = [], []
    for number in range((2 * DAYS_AROUND + 1) * _ORDERS_A_DAY):
        day, turn = divmod(number, _ORDERS_A_DAY)
        time = dt.time(9 + 3 * turn, number * 7 % 60)
        ordered_at = dt.datetime.combine(first + dt.timedelta(days=day), time)
        customer = number * 5 % len(_CUSTOMERS) + 1
        status = _STATUSES[number % len(_STATUSES)]
        orders.append((number + 1, customer, status, ordered_at.isoformat(" ")))
        for extra in range(number % 3 + 1):
            product = (number + extra) % len(_PRODUCTS) + 1
            items.append((len(items) + 1, number + 1, product, extra + 1))
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.executescript(_TABLES)
        connection.executemany(
            "INSERT INTO customers (name, city) VALUES (?, ?)", _CUSTOMERS
        )
        connection.executemany(
            "INSERT INTO products (name, category, price) VALUES (?, ?, ?)", _PRODUCTS
        )
        connection.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", orders)
        connection.executemany("INSERT INTO order_items VALUES (?, ?, ?, ?)", items)
