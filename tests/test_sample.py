"""The database to try Debussy with."""

import datetime as dt
import sqlite3
from contextlib import closing

import pytest

from debussy.application.errors import ApplicationError
from debussy.application.sample import DAYS_AROUND, create_sample_database

TODAY = dt.date(2026, 8, 1)


def test_the_sample_has_orders_around_today(tmp_path):
    path = tmp_path / "new/sample.db"
    create_sample_database(path, TODAY)
    with closing(sqlite3.connect(path)) as connection:

        def one(query):
            return connection.execute(query).fetchone()

        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        days = f"{TODAY - dt.timedelta(DAYS_AROUND)}", f"{TODAY + dt.timedelta(30)}"
        assert one(
            "SELECT min(date(ordered_at)), max(date(ordered_at)) FROM orders"
        ) == (days)
        assert one("SELECT count(DISTINCT date(ordered_at)) FROM orders") == (61,)
        assert one("SELECT count(DISTINCT customer_id) FROM orders") == (8,)
        assert one("SELECT count(DISTINCT product_id) FROM order_items") == (6,)


def test_a_file_that_exists_is_not_touched(tmp_path):
    path = tmp_path / "mine.db"
    path.write_text("mine")
    with pytest.raises(ApplicationError, match="another name"):
        create_sample_database(path)
    assert path.read_text() == "mine"
