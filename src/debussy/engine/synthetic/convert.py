"""Values as the Python objects a database driver takes for an ISO column type."""

import datetime as dt
import json
from decimal import Decimal, InvalidOperation
from typing import Any

from debussy.core.contracts.types import ColumnType

#: ISO type name -> the lowest and the highest number it holds.
INTEGERS = {
    "SMALLINT": (-(2**15), 2**15 - 1),
    "INTEGER": (-(2**31), 2**31 - 1),
    "BIGINT": (-(2**63), 2**63 - 1),
}
NUMBERS = (*INTEGERS, "DECIMAL", "REAL", "DOUBLE PRECISION")
TEXTS = ("CHAR", "VARCHAR")
BYTES = ("BINARY", "VARBINARY")
#: The types that hold when a row was created or changed.
MOMENTS = ("DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE")
#: Every type a generated column may have.
SUPPORTED = (*TEXTS, *BYTES, *NUMBERS, "BOOLEAN", "TIME", *MOMENTS, "JSON")


def convert(value: Any, kind: ColumnType, strict: bool = False) -> Any:
    """``value`` as a value of the type ``kind``. ``None`` stays ``None``.

    A number out of the type's range becomes its limit, and a text its first characters;
    with ``strict``, both are a ``ValueError``, for a value the pipeline's author wrote.
    """
    if value is None:
        return None
    try:
        found = _CONVERTERS[kind.name](value, kind)
    except (TypeError, ValueError, InvalidOperation, AttributeError):
        raise ValueError(f"{value!r} is not a value of the type {kind}") from None
    if strict and _loses(value, found, kind):
        raise ValueError(f"{value!r} does not fit in the type {kind}")
    return found


def checked(value: Any, kind: ColumnType) -> Any:
    """``value`` as ``kind``, or a ``ValueError`` when it is out of the type's range.

    For a value from the author's code: a number may lose the digits the type has no place
    for, as the result of a division does.
    """
    found = convert(value, kind)
    if found is None:
        return None
    if kind.name in INTEGERS or kind.name == "DECIMAL":
        fits = abs(Decimal(str(value)) - found) < 1
    elif kind.name in BYTES:
        fits = len(value if isinstance(value, bytes) else str(value).encode()) == len(
            found
        )
    else:
        fits = not _loses(value, found, kind)
    if not fits:
        raise ValueError(f"{value!r} does not fit in the type {kind}")
    return found


def _loses(value, found, kind: ColumnType) -> bool:
    if kind.name in INTEGERS or kind.name == "DECIMAL":
        return Decimal(str(value)) != found
    return kind.name in TEXTS and str(value) != found


def _number(value):
    if isinstance(value, bool):
        raise TypeError("a boolean is not a number")
    return value


def _integer(value, kind: ColumnType) -> int:
    low, high = INTEGERS[kind.name]
    return min(max(int(round(Decimal(str(_number(value))))), low), high)


def _decimal(value, kind: ColumnType) -> Decimal:
    number = Decimal(f"{Decimal(str(_number(value))):.{kind.scale}f}")
    top = Decimal(10 ** (kind.precision or 0) - 1).scaleb(-(kind.scale or 0))
    return min(max(number, -top), top)


def _float(value, kind: ColumnType) -> float:
    return float(_number(value))


def _text(value, kind: ColumnType) -> str:
    return str(value)[: kind.length]


def _bytes(value, kind: ColumnType) -> bytes:
    data = value if isinstance(value, bytes) else str(value).encode()
    return data[: kind.length]


def _boolean(value, kind: ColumnType) -> bool:
    if not isinstance(value, (bool, int)):
        raise TypeError("not a boolean")
    return bool(value)


def _date(value, kind: ColumnType) -> dt.date:
    if isinstance(value, dt.datetime):
        return dt.date(value.year, value.month, value.day)
    if isinstance(value, dt.date):
        return value
    return dt.datetime.fromisoformat(value).date()


def _time(value, kind: ColumnType) -> dt.time:
    if isinstance(value, dt.datetime):
        value = value.time()
    if not isinstance(value, dt.time):
        value = dt.time.fromisoformat(value)
    return value.replace(microsecond=_cut(value.microsecond, kind), tzinfo=None)


def _timestamp(value, kind: ColumnType) -> dt.datetime:
    if not isinstance(value, dt.datetime):
        value = (
            dt.datetime(value.year, value.month, value.day)
            if isinstance(value, dt.date)
            else dt.datetime.fromisoformat(value)
        )
    value = value if value.tzinfo else value.replace(tzinfo=dt.UTC)
    value = value.astimezone(dt.UTC)
    value = value.replace(microsecond=_cut(value.microsecond, kind))
    return value if "ZONE" in kind.name else value.replace(tzinfo=None)


def _cut(microseconds: int, kind: ColumnType) -> int:
    """``microseconds`` with the digits the type keeps, never rounded up."""
    return microseconds - microseconds % seconds_unit(kind)


def seconds_unit(kind: ColumnType) -> int:
    """The microseconds of the last digit of the type's fractional seconds."""
    return 10 ** max(6 - (6 if kind.precision is None else kind.precision), 0)


def _json(value, kind: ColumnType):
    json.dumps(value)
    return value


_CONVERTERS = {
    **dict.fromkeys(INTEGERS, _integer),
    **dict.fromkeys(TEXTS, _text),
    **dict.fromkeys(BYTES, _bytes),
    "DECIMAL": _decimal,
    "REAL": _float,
    "DOUBLE PRECISION": _float,
    "BOOLEAN": _boolean,
    "DATE": _date,
    "TIME": _time,
    "TIMESTAMP": _timestamp,
    "TIMESTAMP WITH TIME ZONE": _timestamp,
    "JSON": _json,
}
