"""The values of the columns, for any rows."""

import datetime as dt
from decimal import Decimal

import numpy as np
import pytest

from debussy.engine.synthetic import fakes
from debussy.engine.synthetic.definitions import read_tables
from debussy.engine.synthetic.timeline import Timeline, microseconds
from debussy.engine.synthetic.values import Values
from tests.engine_synthetic.tables import child, column, table

START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
ROWS = np.arange(1, 5001)


def _values(*movements, days: int = 1) -> tuple[Values, dict]:
    tables = read_tables(movements)
    until = microseconds(START + dt.timedelta(days=days))
    timelines = {
        name: Timeline(found.volume, 42, name, microseconds(START), until)
        for name, found in tables.items()
    }
    return Values(tables, timelines, 42, "en_US", START), tables


def _column(kind: str, generator: dict, rows=ROWS, **more) -> list:
    movement = table(columns=[column("x", kind, generator, **more)])
    movement["volume"] = {"initial": 5000}
    values, tables = _values(movement)
    found = values.frame(tables["things"], rows)["x"].tolist()
    # Any rows, in any order, have the values they have among the others.
    some = np.array([rows[-1], rows[0]])
    again = values.frame(tables["things"], some)["x"].tolist()
    assert again == [found[-1], found[0]]
    return found


def test_a_sequence():
    assert _column("BIGINT", {"sequence": {"start": 10, "step": 5}}, ROWS[:3]) == [
        10,
        15,
        20,
    ]
    assert _column("VARCHAR(5)", {"sequence": {}}, ROWS[:2]) == ["1", "2"]


def test_a_sequence_past_the_type_is_an_error():
    with pytest.raises(ValueError, match="column x: the sequence reached a number"):
        _column("SMALLINT", {"sequence": {"step": 100}})


def test_a_choice_and_its_weights():
    found = _column("VARCHAR(1)", {"choice": {"values": ["a", "b"], "weights": [9, 1]}})
    assert found.count("a") / len(found) == pytest.approx(0.9, abs=0.02)


def test_a_unique_choice_has_each_value_once():
    generator = {"choice": {"values": ["a", "b", "c"]}, "unique": True}
    movement = table(columns=[column("x", "VARCHAR(1)", generator)])
    movement["volume"] = {"initial": 3}
    values, tables = _values(movement)
    assert values.frame(tables["things"], np.arange(1, 4))["x"].tolist() == [
        "a",
        "b",
        "c",
    ]


@pytest.mark.parametrize(
    ("generator", "mean"),
    [
        ({"uniform": {"low": 0, "high": 10}}, 5),
        ({"normal": {"mean": 50, "sd": 5}}, 50),
        ({"lognormal": {"mean": 2, "sigma": 0.5}}, np.exp(2.125)),
        ({"poisson": {"lam": 3}}, 3),
    ],
)
def test_a_distribution(generator, mean):
    found = _column("DOUBLE PRECISION", generator)
    assert np.mean(found) == pytest.approx(mean, rel=0.03)


def test_the_integers_of_a_uniform_are_as_likely_as_each_other():
    found = _column("INTEGER", {"uniform": {"low": 1, "high": 4}})
    counts = np.bincount(found) / len(found)
    assert counts.tolist() == pytest.approx([0, 0.25, 0.25, 0.25, 0.25], abs=0.03)


def test_zipf_numbers():
    found = _column("INTEGER", {"zipf": {"a": 2}})
    assert found.count(1) / len(found) == pytest.approx(0.61, abs=0.03)


def test_round_min_and_max():
    generator = {"normal": {"mean": 0, "sd": 9}, "round": 1, "min": -1.5, "max": 2}
    found = _column("DECIMAL(6, 3)", generator)
    assert (min(found), max(found)) == (Decimal("-1.5"), Decimal(2))
    assert all(value * 10 == int(value * 10) for value in found)


def test_nulls():
    found = _column("INTEGER", {"constant": 7}, null_fraction=0.25)
    assert found.count(None) / len(found) == pytest.approx(0.25, abs=0.02)
    assert set(found) == {None, 7}


def test_the_times_of_a_new_row():
    values, tables = _values(table(volume={"initial": 10, "history": "2d"}))
    frame = values.frame(tables["things"], np.arange(1, 11))
    assert frame["created_at"].tolist() == frame["updated_at"].tolist()
    start = START.replace(tzinfo=None)
    assert all(
        start - dt.timedelta(days=2) <= moment < start for moment in frame["created_at"]
    )


@pytest.fixture
def small_pool(monkeypatch):
    pytest.importorskip("faker")
    monkeypatch.setattr(fakes.pool, "__defaults__", (20,))


def test_faker_values_come_from_a_pool(small_pool):
    found = _column("VARCHAR(50)", {"faker": "name"})
    assert 10 < len(set(found)) <= 20


def test_unique_faker_values(small_pool):
    emails = _column("VARCHAR(30)", {"faker": "email", "unique": True})
    assert len(set(emails)) == len(emails)
    assert emails[4].partition("@")[0].endswith("-5")
    assert max(map(len, emails)) <= 30
    names = _column("VARCHAR", {"faker": "name", "unique": True})
    assert names[4].endswith("-5")
    # With no room for the domain, the number stays.
    assert _column("VARCHAR(6)", {"faker": "email", "unique": True})[-1][-5:] == "-5000"


def test_a_unique_text_that_does_not_fit(small_pool):
    with pytest.raises(ValueError, match="too short for the unique value of row 100"):
        _column("VARCHAR(3)", {"faker": "name", "unique": True})


def test_a_faker_value_of_another_type(small_pool):
    with pytest.raises(ValueError, match="Movement things, column x: .* INTEGER"):
        _column("INTEGER", {"faker": "name"})


@pytest.mark.parametrize("reference", [{}, {"zipf": {"a": 1.3}}])
def test_a_reference_is_a_row_created_before(reference):
    values, tables = _values(
        table(volume={"initial": 50, "history": "10d", "per_day": 100}),
        child("things", reference=reference, volume={"per_day": 2000}),
    )
    children = values.frame(tables["children"], np.arange(1, 2001))
    parents = values.frame(tables["things"], np.arange(1, 151))
    created = dict(zip(parents["things_id"], parents["created_at"], strict=True))
    referenced = children["things_id"].tolist()
    assert all(
        created[parent] <= moment
        for parent, moment in zip(referenced, children["created_at"], strict=True)
    )
    assert len(set(referenced)) > 100
    top = np.bincount(referenced).max() / 2000
    assert top > 0.2 if reference else top < 0.05


def test_the_columns_of_a_composite_foreign_key_are_from_the_same_row():
    parent = table(
        columns=[column("code", "INTEGER", {"uniform": {"low": 1, "high": 10**6}})]
    )
    parent["primary_key"] = ["things_id", "code"]
    movement = table(
        "children",
        [
            column("thing", "BIGINT", {"reference": {}}, null_fraction=0.2),
            column("thing_code", "INTEGER", {"reference": {}}, null_fraction=0.2),
        ],
        foreign_keys=[
            {
                "columns": ["thing", "thing_code"],
                "references": {"movement": "things", "columns": ["things_id", "code"]},
            }
        ],
    )
    values, tables = _values(parent, movement)
    frame = values.frame(tables["things"], np.arange(1, 101))
    keys = set(zip(frame["things_id"], frame["code"], strict=True)) | {(None, None)}
    children = values.frame(tables["children"], np.arange(1, 101))
    found = set(zip(children["thing"], children["thing_code"], strict=True))
    assert (None, None) in found
    assert found <= keys


def test_a_reference_to_the_same_table_is_an_earlier_row():
    movement = table(
        columns=[column("parent", "BIGINT", {"reference": {}})],
        foreign_keys=[
            {
                "columns": ["parent"],
                "references": {"movement": "things", "columns": ["things_id"]},
            }
        ],
    )
    values, tables = _values(movement)
    found = values.frame(tables["things"], np.arange(1, 101))["parent"].tolist()
    assert found[0] is None
    assert all(parent < row for row, parent in enumerate(found[1:], start=2))


def test_the_versions_of_a_row():
    movement = table(
        columns=[
            column("status", "VARCHAR(9)", {"constant": "new"}),
            column("price", "INTEGER", {"uniform": {"low": 1, "high": 10**6}}),
            column("gone", "TIMESTAMP", {"constant": None}),
        ],
        updates={
            "fraction_per_window": 1,
            "columns": {
                "status": {"transitions": {"new": ["paid"], "paid": ["sent", "lost"]}},
                "price": {"regenerate": True},
            },
        },
        soft_deletes={"fraction_per_window": 1, "column": "gone"},
    )
    values, tables = _values(movement)
    rows = np.array([5, 5, 5, 5, 6])
    moments = np.full(5, microseconds(START))
    deleted = np.array([False, False, False, True, False])
    frame = values.frame(
        tables["things"], rows, np.array([0, 1, 2, 3, 2]), moments, deleted
    )
    status = frame["status"].tolist()
    assert status[:2] == ["new", "paid"]
    assert status[2] in ("sent", "lost")
    assert status[3] == status[2]
    assert len(set(frame["price"][:4])) == 4
    assert frame["things_id"].tolist() == rows.tolist()
    now = START.replace(tzinfo=None)
    assert frame["updated_at"].tolist() == [now] * 5
    assert frame["gone"].tolist() == [None, None, None, now, None]


def test_no_rows():
    values, tables = _values(table())
    assert len(values.frame(tables["things"], np.zeros(0, dtype=np.int64))) == 0
