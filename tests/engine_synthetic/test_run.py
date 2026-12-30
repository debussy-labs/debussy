"""The ``synthetic.*`` actions, on SQLite."""

import datetime as dt
import json
import sqlite3

import pytest

from debussy.engine.synthetic import run
from tests.engine_synthetic.tables import child, column, table

START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
HOUR = dt.timedelta(hours=1)


@pytest.fixture
def path(tmp_path, monkeypatch):
    path = tmp_path / "shop.db"
    monkeypatch.setenv("SHOP_WRITE", json.dumps({"path": str(path)}))
    return path


def _target(movements: list[dict]) -> dict:
    return {
        "target_type": "sqlite",
        "connection": "env:SHOP_WRITE",
        "database": "shop",
        "movements": movements,
    }


def _prepare(movements, **more):
    return run.prepare_target(**_target(movements), **more)


def _generate(movements, name: str, first: float, last: float, **more) -> dict:
    params = {
        "seed": 42,
        "start_date": "2026-01-01T00:00:00",
        "data_interval_start": (START + first * HOUR).isoformat(),
        "data_interval_end": (START + last * HOUR).isoformat(),
        **more,
    }
    return run.generate(**_target(movements), movement=name, **params)


def _rows(path, sql: str) -> list[tuple]:
    with sqlite3.connect(path) as connection:
        return connection.execute(sql).fetchall()


ORDERS = table(
    "orders",
    [
        column("status", "VARCHAR(9)", {"choice": {"values": ["new", "paid", "sent"]}}),
        column("total", "DECIMAL(30, 2)", {"lognormal": {"mean": 3, "sigma": 1}}),
        column("tags", "JSON", {"choice": {"values": [["a"], {"b": 1}]}}),
        column("gone", "TIMESTAMP", {"constant": None}),
    ],
    volume={"initial": 200, "per_hour": 50},
    updates={
        "fraction_per_window": 0.2,
        "columns": {"status": {"transitions": {"new": ["paid"], "paid": ["sent"]}}},
    },
    soft_deletes={"fraction_per_window": 0.05, "column": "gone"},
)
ITEMS = child("orders", "items", volume={"initial": 300, "per_hour": 80})
SHOP = [ITEMS, ORDERS]


def _run(first: float, last: float) -> None:
    for name in ("orders", "items"):
        _generate(SHOP, name, first, last)


def test_the_runs_write_the_history_the_new_rows_and_the_changes(path, monkeypatch):
    monkeypatch.setattr(run, "BATCH_SIZE", 70)
    assert _prepare(SHOP)["created"] == ["orders", "items"]
    first = _generate(SHOP, "orders", 0, 1)
    assert (first["table"], first["created"]) == ("orders", 250)
    _generate(SHOP, "items", 0, 1)
    second = _generate(SHOP, "orders", 1, 2)
    assert second["created"] == 50
    assert second["updated"] > 10
    assert second["deleted"] > 0
    _generate(SHOP, "items", 1, 2)

    assert _rows(path, "SELECT count(*), max(orders_id) FROM orders") == [(300, 300)]
    assert _rows(path, "PRAGMA foreign_key_check") == []
    changed = "updated_at >= '2026-01-01 01' AND created_at < '2026-01-01 01'"
    count = second["updated"] + second["deleted"]
    assert _rows(path, f"SELECT count(*) FROM orders WHERE {changed}") == [(count,)]
    gone = "SELECT count(*) FROM orders WHERE gone = updated_at AND " + changed
    assert _rows(path, gone) == [(second["deleted"],)]
    # A number with more digits than a floating point one keeps is text in SQLite.
    assert _rows(path, "SELECT DISTINCT typeof(total) FROM orders") == [("text",)]


def test_running_an_interval_again_writes_the_same_rows(path):
    _prepare(SHOP)
    _run(0, 1)
    _run(1, 2)
    before = [_rows(path, f"SELECT * FROM {name}") for name in ("orders", "items")]
    _run(1, 2)
    assert before == [
        _rows(path, f"SELECT * FROM {name}") for name in ("orders", "items")
    ]


@pytest.mark.parametrize(
    "volume",
    [
        {"initial": 9, "per_hour": 80, "growth": 0.5},
        {"per_parent": {"movement": "orders", "values": [0, 1, 4]}},
    ],
)
def test_the_new_rows_do_not_depend_on_the_length_of_the_intervals(path, volume):
    movement = child("orders", "items", volume=volume)
    movements = [movement, table("orders", volume={"initial": 9, "per_hour": 50})]
    _prepare(movements)
    for name in ("orders", "items"):
        for hour in range(4):
            _generate(movements, name, hour, hour + 1)
    before = _rows(path, "SELECT * FROM items")
    _prepare(movements, reset=True)
    assert _rows(path, "SELECT count(*) FROM items") == [(0,)]
    for name in ("orders", "items"):
        _generate(movements, name, 0, 4)
    assert _rows(path, "SELECT * FROM items") == before


def test_a_database_without_a_json_type_gets_its_text(path, monkeypatch):
    """As SQL Server, whose column is an ``NVARCHAR(MAX)``."""
    from debussy.provider.database.sqlite import types

    monkeypatch.setitem(types._TYPES, "JSON", "TEXT")
    _prepare([ORDERS])
    _generate([ORDERS], "orders", 0, 1)
    assert set(_rows(path, "SELECT DISTINCT tags FROM orders")) == {
        ('["a"]',),
        ('{"b": 1}',),
    }


def test_a_row_with_no_transition_left_does_not_change(path):
    movement = table(
        columns=[column("status", "VARCHAR(9)", {"constant": "new"})],
        updates={
            "fraction_per_window": 1,
            "columns": {"status": {"transitions": {"new": ["paid"]}}},
        },
    )
    _prepare([movement])
    assert _generate([movement], "things", 0, 1)["updated"] == 100
    assert _generate([movement], "things", 1, 2)["updated"] == 0
    assert _rows(path, "SELECT DISTINCT status FROM things") == [("paid",)]


def test_an_interval_that_starts_after_the_start_date_has_the_initial_rows(path):
    _prepare(SHOP)
    assert _generate(SHOP, "orders", 0.5, 1.5)["created"] == 275


def test_the_intervals_that_have_no_data(path):
    with pytest.raises(ValueError, match="empty.*--data-interval-end"):
        _generate(SHOP, "orders", 1, 1)
    with pytest.raises(ValueError, match="before the pipeline's start_date"):
        _generate(SHOP, "orders", -2, -1)


def test_a_parent_without_rows_is_an_error(path):
    movements = [table(volume={"per_day": 1}), child("things")]
    with pytest.raises(ValueError, match="references things, which has no rows yet"):
        _generate(movements, "children", 0, 1)


def test_a_run_before_the_first_one_says_what_to_run(path, monkeypatch):
    _prepare(SHOP)
    real = run.upsert_frames

    def with_foreign_keys(settings, *args):
        import sqlalchemy

        @sqlalchemy.event.listens_for(sqlalchemy.Engine, "connect")
        def _on(connection, _record):
            connection.execute("PRAGMA foreign_keys = ON")

        try:
            return real(settings, *args)
        finally:
            sqlalchemy.event.remove(sqlalchemy.Engine, "connect", _on)

    monkeypatch.setattr(run, "upsert_frames", with_foreign_keys)
    with pytest.raises(ValueError, match="Table items refused a row.*reset=true"):
        _generate(SHOP, "items", 5, 6)


def test_the_connection_of_the_orchestrator(path, monkeypatch):
    settings = {"type": "sqlite", "path": str(path)}
    monkeypatch.setattr(
        run, "connection_reader", lambda kind: {"shop_db": settings}.__getitem__
    )
    target = _target([table()]) | {"connection": "shop_db"}
    assert run.prepare_target(**target)["created"] == ["things"]
    # A secret is not one of its connections.
    assert _prepare([table()])["created"] == []


def test_the_local_orchestrator_runs_the_actions(path):
    from debussy.core.contracts.actions import synthetic
    from debussy.orchestrator.local.actions import actions

    found = actions.resolve(synthetic.PREPARE_TARGET)(**_target([table()]))
    assert found == {"created": ["things"], "added": []}
