"""Checked values of a YAML file, whose errors say where the mistake is.

``where`` is the start of each message, such as ``Movement orders, column total``.
"""

import datetime as dt
import re
from collections.abc import Iterable

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_DURATION = re.compile(r"([1-9][0-9]*)([mhd])")
_DURATION_UNITS = {"m": "minutes", "h": "hours", "d": "days"}


def mapping(value, where: str) -> dict:
    if not isinstance(value, dict):
        raise ValueError(f"{where} must be a mapping")
    return value


def items(value, where: str) -> list:
    if not isinstance(value, list) or not value:
        raise ValueError(f"{where} must be a list with at least one item")
    return value


def known_keys(value: dict, keys: Iterable[str], where: str) -> None:
    unknown = [str(key) for key in value if key not in keys]
    if unknown:
        valid = ", ".join(keys)
        raise ValueError(
            f"{where}: unknown {', '.join(unknown)}"
            + (f" (valid: {valid})" if valid else " (it takes no keys)")
        )


def identifier(value, where: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise ValueError(
            f"{where} must be a name of letters, digits and _, not {value!r}"
        )
    return value


def identifiers(value, where: str) -> tuple[str, ...]:
    names = tuple(identifier(item, where) for item in items(value, where))
    if len(set(names)) != len(names):
        raise ValueError(f"{where}: a column repeats")
    return names


def number(value, where: str, low: float | None = None, high: float | None = None):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{where} must be a number, not {value!r}")
    if (low is not None and value < low) or (high is not None and value > high):
        limits = f"from {low}" + (f" to {high}" if high is not None else "")
        raise ValueError(f"{where} must be {limits}, not {value!r}")
    return value


def duration(value, where: str) -> dt.timedelta:
    match = _DURATION.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        raise ValueError(
            f"{where} must be a number of minutes, hours or days, such as 90d, not "
            f"{value!r}"
        )
    return dt.timedelta(**{_DURATION_UNITS[match[2]]: int(match[1])})


def weights(value, where: str) -> tuple[float, ...]:
    found = tuple(number(weight, where, low=0) for weight in items(value, where))
    if not sum(found):
        raise ValueError(f"{where}: one weight must be more than 0")
    return found
