"""A column of a synthetic table and the generator of its values, read and checked.

Every mistake is a ``ValueError`` that starts with ``where``: the movement and the column.
"""

import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from debussy.core.contracts import types
from debussy.engine.synthetic import convert, reading

#: The numeric generators -> their keys, all of them numbers.
NUMERIC = {
    "uniform": ("low", "high"),
    "normal": ("mean", "sd"),
    "lognormal": ("mean", "sigma"),
    "poisson": ("lam",),
    "zipf": ("a",),
}
#: Every generator.
GENERATORS = (
    "sequence",
    "faker",
    "choice",
    *NUMERIC,
    "reference",
    "created_at",
    "updated_at",
    "constant",
    "callable",
    "position",
)
#: What changes the values of a generator.
MODIFIERS = ("unique", "round", "min", "max")
_FUNCTION = re.compile(r"[A-Za-z_]\w*(\.[A-Za-z_]\w*)*:[A-Za-z_]\w*", re.ASCII)


@dataclass(frozen=True)
class Column:
    """A column, and the generator of its values."""

    name: str
    type: types.ColumnType
    generator: str
    #: The generator's own keys: a mapping, or the value of a ``constant``.
    options: Any = None
    description: str | None = None
    null_fraction: float = 0
    unique: bool = False
    round: int | None = None
    min: float | None = None
    max: float | None = None

    @property
    def is_null(self) -> bool:
        """Whether every value is null, as in a column of soft deletes."""
        return self.generator == "constant" and self.options is None

    def as_contract(self) -> dict:
        """The column as the databases' ``column_type`` takes it."""
        return {"name": self.name, "type": str(self.type)}


def read_column(item, where: str) -> Column:
    name = reading.identifier(
        reading.mapping(item, f"{where}: a column").get("name"),
        f"{where}: columns: name",
    )
    where = f"{where}, column {name}"
    reading.known_keys(
        item, ("name", "type", "description", "null_fraction", "generator"), where
    )
    kind = _read_type(item, where)
    given = reading.mapping(item.get("generator"), f"{where}: generator")
    reading.known_keys(given, (*GENERATORS, *MODIFIERS), f"{where}: generator")
    kinds = [key for key in given if key in GENERATORS]
    if len(kinds) != 1:
        raise ValueError(
            f"{where}: generator needs one of {', '.join(GENERATORS)}"
            + (f", not {' and '.join(kinds)}" if kinds else "")
        )
    generator = kinds[0]
    column = Column(
        name=name,
        type=kind,
        generator=generator,
        options=_OPTIONS.get(generator, _no_options)(given[generator], kind, where),
        description=item.get("description"),
        null_fraction=reading.number(
            item.get("null_fraction", 0), f"{where}: null_fraction", low=0, high=1
        ),
        unique=given.get("unique", False),
        round=given.get("round"),
        min=given.get("min"),
        max=given.get("max"),
    )
    _check_modifiers(column, where)
    _check_type(column, where)
    return column


def given_column(item: dict, rows: tuple[dict, ...], where: str) -> Column:
    """A column with no generator: its values are the ones of ``rows``."""
    name = reading.identifier(item.get("name"), f"{where}: columns: name")
    where = f"{where}, column {name}"
    reading.known_keys(item, ("name", "type", "description"), f"{where}, from rows")
    kind = _read_type(item, where)
    values = []
    for number, row in enumerate(rows, start=1):
        if name not in row:
            raise ValueError(
                f"{where}: row {number} of rows has no {name}. Give the column a "
                "generator, or every row a value"
            )
        value = row[name]
        if kind.name == "BOOLEAN" and str(value).lower() in ("true", "false"):
            value = str(value).lower() == "true"
        values.append(checked_value(value, kind, f"{where}: row {number}"))
    return Column(
        name, kind, "given", {"values": values}, description=item.get("description")
    )


def _read_type(item, where: str) -> types.ColumnType:
    try:
        kind = types.parse(item.get("type"))
    except ValueError as error:
        raise ValueError(f"{where}: {error}") from None
    if kind.name not in convert.SUPPORTED or kind.array:
        raise ValueError(f"{where}: synthetic data has no values of the type {kind}")
    return kind


def _no_options(value, kind, where: str) -> dict:
    reading.known_keys(reading.mapping(value or {}, where), (), where)
    return {}


def _sequence_options(value, kind, where: str) -> dict:
    where = f"{where}: sequence"
    options = {"start": 1, "step": 1, **reading.mapping(value or {}, where)}
    reading.known_keys(options, ("start", "step"), where)
    for key, number in options.items():
        if isinstance(number, bool) or not isinstance(number, int) or number < 1:
            raise ValueError(
                f"{where}: {key} must be an integer from 1, not {number!r}"
            )
    return options


def _faker_options(value, kind, where: str) -> dict:
    where = f"{where}: faker"
    options = (
        {"provider": value} if isinstance(value, str) else reading.mapping(value, where)
    )
    reading.known_keys(options, ("provider", "args"), where)
    provider = options.get("provider")
    if not isinstance(provider, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", provider):
        raise ValueError(f"{where} needs the name of a provider, such as email")
    args = reading.mapping(options.get("args") or {}, f"{where}: args")
    return {"provider": provider, "args": args}


def _callable_options(value, kind, where: str) -> dict:
    where = f"{where}: callable"
    options = reading.mapping(value, where)
    reading.known_keys(options, ("function", "params"), where)
    function = options.get("function")
    if not isinstance(function, str) or not _FUNCTION.fullmatch(function):
        raise ValueError(
            f"{where}: function must be module:name, such as shop.values:tax_id, not "
            f"{function!r}"
        )
    params = reading.mapping(options.get("params") or {}, f"{where}: params")
    for name in params:
        reading.identifier(name, f"{where}: params: a name")
    return {"function": function, "params": params}


def _choice_options(value, kind, where: str) -> dict:
    where = f"{where}: choice"
    options = reading.mapping(value, where)
    reading.known_keys(options, ("values", "weights"), where)
    values = reading.items(options.get("values"), f"{where}: values")
    weights = options.get("weights", [1] * len(values))
    if len(reading.items(weights, f"{where}: weights")) != len(values):
        raise ValueError(f"{where}: give one weight for each of the values")
    return {
        "values": [checked_value(item, kind, where) for item in values],
        "weights": reading.weights(weights, f"{where}: weights"),
    }


def _numeric_options(generator: str) -> Callable:
    def read(value, kind, where: str) -> dict:
        where = f"{where}: {generator}"
        options, keys = reading.mapping(value, where), NUMERIC[generator]
        reading.known_keys(options, keys, where)
        found = {
            key: reading.number(options.get(key), f"{where}: {key}") for key in keys
        }
        low, last = 1 if generator == "zipf" else 0, keys[-1]
        if generator == "uniform":
            if found["low"] > found["high"]:
                raise ValueError(f"{where}: low is over high")
        elif found[last] <= low:
            raise ValueError(f"{where}: {last} must be more than {low}")
        return found

    return read


def _reference_options(value, kind, where: str) -> dict:
    options = reading.mapping(value or {}, f"{where}: reference")
    where = f"{where}: reference"
    reading.known_keys(options, ("zipf", "weights"), where)
    if len(options) > 1:
        raise ValueError(f"{where}: give zipf or weights, not both")
    if "weights" in options:
        name = options["weights"]
        return {"weights": reading.identifier(name, f"{where}: weights")}
    if "zipf" in options:
        return _OPTIONS["zipf"](options["zipf"], kind, where)
    return {}


def checked_value(value, kind: types.ColumnType, where: str):
    try:
        return convert.convert(value, kind, strict=True)
    except ValueError as error:
        raise ValueError(f"{where}: {error}") from None


_OPTIONS: dict[str, Callable] = {
    "sequence": _sequence_options,
    "faker": _faker_options,
    "choice": _choice_options,
    **{generator: _numeric_options(generator) for generator in NUMERIC},
    "reference": _reference_options,
    "constant": checked_value,
    "callable": _callable_options,
}


def _check_modifiers(column: Column, where: str) -> None:
    if not isinstance(column.unique, bool):
        raise ValueError(f"{where}: unique must be true or false")
    if column.unique and not (
        column.generator in ("sequence", "choice")
        or (column.generator == "faker" and column.type.name in convert.TEXTS)
    ):
        raise ValueError(
            f"{where}: unique is for a sequence, a choice, or a faker text"
        )
    limits = {"round": column.round, "min": column.min, "max": column.max}
    given = {key: value for key, value in limits.items() if value is not None}
    if given and column.generator not in NUMERIC:
        raise ValueError(
            f"{where}: {', '.join(given)} is for {', '.join(NUMERIC)}, "
            f"not {column.generator}"
        )
    for key, value in given.items():
        reading.number(value, f"{where}: {key}")
    if column.round is not None and (
        not isinstance(column.round, int) or column.round < 0
    ):
        raise ValueError(f"{where}: round must be a number of digits")
    if column.min is not None and column.max is not None and column.min > column.max:
        raise ValueError(f"{where}: min is over max")


def _check_type(column: Column, where: str) -> None:
    allowed = None
    if column.generator in NUMERIC:
        allowed = convert.NUMBERS
    elif column.generator == "sequence":
        allowed = (*convert.INTEGERS, "DECIMAL", *convert.TEXTS)
    elif column.generator == "position":
        allowed = tuple(convert.INTEGERS)
    elif column.generator in ("created_at", "updated_at"):
        allowed = convert.MOMENTS
    if allowed and column.type.name not in allowed:
        raise ValueError(
            f"{where}: the generator {column.generator} is for the types "
            f"{', '.join(allowed)}, not {column.type}"
        )
