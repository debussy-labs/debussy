"""Values as the Python objects of an ISO type."""

import datetime as dt
from decimal import Decimal

import pytest

from debussy.core.contracts import types
from debussy.engine.synthetic.convert import convert

NOON = dt.datetime(2026, 1, 2, 12, 0, 1, 123456, tzinfo=dt.UTC)


@pytest.mark.parametrize(
    ("value", "kind", "expected"),
    [
        (None, "BIGINT", None),
        (2.6, "INTEGER", 3),
        (99_999, "SMALLINT", 32_767),
        (-99_999, "SMALLINT", -32_768),
        (1.005, "DECIMAL(5, 1)", Decimal("1.0")),
        (1234567, "DECIMAL(5, 2)", Decimal("999.99")),
        (1, "REAL", 1.0),
        ("abcdef", "VARCHAR(3)", "abc"),
        (12, "CHAR(5)", "12"),
        ("abcdef", "VARBINARY(3)", b"abc"),
        (b"ab", "BINARY(3)", b"ab"),
        (1, "BOOLEAN", True),
        (NOON, "DATE", dt.date(2026, 1, 2)),
        (dt.date(2026, 1, 2), "DATE", dt.date(2026, 1, 2)),
        ("2026-01-02", "DATE", dt.date(2026, 1, 2)),
        (NOON, "TIME(3)", dt.time(12, 0, 1, 123000)),
        ("10:11:12.5", "TIME(0)", dt.time(10, 11, 12)),
        (NOON, "TIMESTAMP(0)", dt.datetime(2026, 1, 2, 12, 0, 1)),
        (dt.date(2026, 1, 2), "TIMESTAMP", dt.datetime(2026, 1, 2)),
        ("2026-01-02T09:00:01.123456-03:00", "TIMESTAMP WITH TIME ZONE", NOON),
        ({"a": [1]}, "JSON", {"a": [1]}),
    ],
)
def test_convert(value, kind, expected):
    found = convert(value, types.parse(kind))
    assert found == expected
    assert type(found) is type(expected)


@pytest.mark.parametrize(
    ("value", "kind"),
    [
        ("many", "INTEGER"),
        (True, "INTEGER"),
        ("yes", "BOOLEAN"),
        ("tomorrow", "DATE"),
        (5, "TIMESTAMP"),
        ({1, 2}, "JSON"),
    ],
)
def test_a_value_of_another_type_is_an_error(value, kind):
    with pytest.raises(ValueError, match="is not a value of the type"):
        convert(value, types.parse(kind))


@pytest.mark.parametrize(
    ("value", "kind"),
    [("long text", "VARCHAR(4)"), (1.5, "INTEGER"), (40_000, "SMALLINT")],
)
def test_a_strict_conversion_loses_nothing(value, kind):
    with pytest.raises(ValueError, match="does not fit"):
        convert(value, types.parse(kind), strict=True)


def test_a_strict_conversion_of_a_value_that_fits():
    assert convert("text", types.parse("VARCHAR(4)"), strict=True) == "text"
    assert convert("10.50", types.parse("DECIMAL(4, 2)"), strict=True) == Decimal(
        "10.5"
    )
