"""Values made by Python functions, which the YAML names (ADR-0050)."""

import datetime as dt
import sys
from decimal import Decimal

import numpy as np
import pytest

from debussy.engine.synthetic.definitions import read_tables
from debussy.engine.synthetic.timeline import Timeline, microseconds
from debussy.engine.synthetic.values import Values
from tests.engine_synthetic.tables import column, table

START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
ROWS = np.arange(1, 501)
CODE = """
def draw(random, row):
    return random.randint(0, 10**9)

def follows(random, row, prefix):
    return f"{prefix}{row['status']}{row['made_id']}"

def names(random, row):
    return ",".join(row)

def given(random, row, value):
    return value

def fails(random, row):
    return row["nothing"]

number = 3
"""


@pytest.fixture(autouse=True)
def _module(tmp_path, monkeypatch):
    (tmp_path / "made_functions.py").write_text(CODE)
    monkeypatch.syspath_prepend(tmp_path)
    yield
    sys.modules.pop("made_functions", None)


def _function(name: str, kind: str = "BIGINT", more=None, **params) -> dict:
    options = {"function": f"made_functions:{name}", "params": params}
    return column("x", kind, {"callable": options}, **(more or {}))


STATUS = column("status", "VARCHAR(9)", {"choice": {"values": ["new", "old"]}})


def _frame(columns, rows=ROWS, versions=0, **more):
    tables = read_tables([table("made", columns, {"initial": 500}, **more)])
    made = tables["made"]
    first = microseconds(START)
    timeline = Timeline(made.volume, 42, "made", first, first + 1)
    values = Values(tables, {"made": timeline}, 42, "en_US", START)
    moments = np.full(len(rows), first)
    return values.frame(made, rows, versions, moments)


def _updates(name: str, change: dict) -> dict:
    return {"updates": {"fraction_per_window": 0.1, "columns": {name: change}}}


def test_a_row_has_the_same_value_whatever_rows_are_with_it():
    every = _frame([_function("draw")])["x"].tolist()
    some = _frame([_function("draw")], np.array([500, 1]))["x"].tolist()
    assert some == [every[-1], every[0]]
    assert len(set(every)) == 500


def test_a_function_gets_the_columns_before_its_own_and_its_params():
    late = column("late", "BIGINT", {"constant": 1})
    assert set(_frame([STATUS, _function("names", "VARCHAR"), late])["x"]) == {
        "made_id,status"
    }
    frame = _frame([STATUS, _function("follows", "VARCHAR(50)", prefix="n-")])
    expected = [
        f"n-{status}{number}"
        for status, number in zip(frame["status"], frame["made_id"], strict=True)
    ]
    assert frame["x"].tolist() == expected


def test_an_update_calls_the_function_with_the_changed_row():
    more = _updates("status", {"transitions": {"new": ["old"]}})
    columns = [STATUS, _function("follows", "VARCHAR(50)", prefix="")]
    before = _frame(columns, **more)
    after = _frame(columns, versions=1, **more)
    assert "new1" in before["x"].tolist() or "new2" in before["x"].tolist()
    assert all(value.startswith("old") for value in after["x"])
    # What does not follow from the changed column stays.
    columns = [STATUS, _function("draw")]
    before, after = (_frame(columns, versions=v, **more)["x"].tolist() for v in (0, 1))
    assert before == after


def test_regenerate_gives_the_function_other_numbers():
    more = _updates("x", {"regenerate": True})
    before, after = (
        _frame([_function("draw")], versions=v, **more)["x"].tolist() for v in (0, 1)
    )
    assert not set(before) & set(after)


def test_a_part_of_the_values_may_be_null():
    found = _frame([_function("draw", more={"null_fraction": 0.5})])["x"].tolist()
    assert 200 < found.count(None) < 300


@pytest.mark.parametrize(
    ("kind", "value", "expected"),
    [
        ("BIGINT", None, None),
        ("BIGINT", 2.6, 3),
        ("DECIMAL(5, 2)", 1 / 3, Decimal("0.33")),
        ("VARBINARY(2)", b"ab", b"ab"),
        ("DATE", "2026-01-02", dt.date(2026, 1, 2)),
        ("JSON", {"a": [1]}, {"a": [1]}),
    ],
)
def test_a_returned_value_becomes_the_type_of_the_column(kind, value, expected):
    assert _frame([_function("given", kind, value=value)])["x"][0] == expected


@pytest.mark.parametrize(
    ("kind", "value"),
    [
        ("SMALLINT", 40_000),
        ("DECIMAL(3, 1)", 1000),
        ("VARCHAR(2)", "abc"),
        ("VARBINARY(2)", b"abc"),
    ],
)
def test_a_returned_value_that_does_not_fit_is_an_error(kind, value):
    with pytest.raises(ValueError, match="does not fit in the type") as error:
        _frame([_function("given", kind, value=value)])
    where = "Movement made, column x: the function made_functions:given: "
    assert str(error.value).startswith(where)


def test_a_returned_value_of_another_kind_is_an_error():
    with pytest.raises(ValueError, match="'x' is not a value of the type DATE"):
        _frame([_function("given", "DATE", value="x")])


def test_a_function_that_fails_names_the_row_and_the_column():
    message = r"column x: the function made_functions:fails failed on row 1: KeyError"
    with pytest.raises(ValueError, match=message):
        _frame([_function("fails")])


@pytest.mark.parametrize("name", ["nothing", "number"])
def test_a_function_that_the_module_does_not_have(name):
    with pytest.raises(ValueError, match=f"made_functions has no function {name}"):
        _frame([_function(name)])


def test_a_module_that_cannot_be_imported():
    options = {"function": "no_such_module:value"}
    with pytest.raises(ValueError, match="cannot import no_such_module.*DAGs folder"):
        _frame([column("x", "BIGINT", {"callable": options})])
