"""The tables a ``synthetic_to_rdbms`` pipeline declares, read and checked.

``read_tables`` turns the pipeline's movements, as they are in the YAML, into ``Table``
objects. Every mistake is a ``ValueError`` that names the movement and the column.
"""

import datetime as dt
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from graphlib import CycleError, TopologicalSorter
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
)
#: What changes the values of a generator.
MODIFIERS = ("unique", "round", "min", "max")
#: The period of the initial rows of a table without ``volume.history``.
DEFAULT_HISTORY = "365d"
#: The longest text in a key: SQL Server indexes 900 bytes, of two each.
MAX_KEY_LENGTH = 450

_RATES = {"per_minute": "minute", "per_hour": "hour", "per_day": "day"}


@dataclass(frozen=True)
class Volume:
    """How many rows a table has over time."""

    initial: int
    history: dt.timedelta
    #: The new rows of each ``per`` (``minute``, ``hour`` or ``day``), on average.
    rate: float = 0
    per: str = "day"
    poisson: bool = False
    hour_of_day: tuple[float, ...] = ()
    weekday: tuple[float, ...] = ()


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


@dataclass(frozen=True)
class ForeignKey:
    """A foreign key to the primary key of another table, or of the same one."""

    columns: tuple[str, ...]
    table: str
    references: tuple[str, ...]


@dataclass(frozen=True)
class Table:
    """The table of a movement."""

    name: str
    description: str | None
    primary_key: tuple[str, ...]
    foreign_keys: tuple[ForeignKey, ...]
    volume: Volume
    columns: dict[str, Column]
    #: The part of the earlier rows each run changes, and the columns it changes: column
    #: -> each value and the ones it may change to, or ``None`` for a new value.
    update_fraction: float = 0
    updates: dict[str, dict | None] = field(default_factory=dict)
    delete_fraction: float = 0
    deleted_at: str | None = None

    @property
    def parents(self) -> set[str]:
        """The other tables it references."""
        return {key.table for key in self.foreign_keys} - {self.name}

    def foreign_key_of(self, column: str) -> ForeignKey | None:
        """The foreign key that has ``column``."""
        return next((key for key in self.foreign_keys if column in key.columns), None)

    def is_nullable(self, column: Column) -> bool:
        """Whether ``column`` may be null: the first row has no earlier one to reference."""
        key = self.foreign_key_of(column.name)
        own = key is not None and key.table == self.name
        return column.null_fraction > 0 or column.is_null or own


def read_tables(movements: Iterable[dict]) -> dict[str, Table]:
    """The tables of ``movements``, each after the ones it references."""
    tables: dict[str, Table] = {}
    for movement in movements:
        table = _read_table(movement)
        if table.name in tables:
            raise ValueError(f"Two movements are named {table.name!r}")
        tables[table.name] = table
    for table in tables.values():
        _check_references(table, tables)
    try:
        graph = {table.name: sorted(table.parents) for table in tables.values()}
        order = list(TopologicalSorter(graph).static_order())
    except CycleError as error:
        raise ValueError(
            "The foreign keys of the movements form a cycle, so no table can be "
            f"written first: {' -> '.join(error.args[1])}"
        ) from None
    return {name: tables[name] for name in order}


def _read_table(movement: dict) -> Table:
    name = reading.identifier(
        reading.mapping(movement, "A movement").get("name"), "movements: name"
    )
    where = f"Movement {name}"
    reading.known_keys(
        movement,
        (
            "name",
            "description",
            "primary_key",
            "foreign_keys",
            "volume",
            "columns",
            "updates",
            "soft_deletes",
        ),
        where,
    )
    columns: dict[str, Column] = {}
    for item in reading.items(movement.get("columns"), f"{where}: columns"):
        column = _read_column(item, where)
        if column.name in columns:
            raise ValueError(f"{where}: two columns are named {column.name!r}")
        columns[column.name] = column
    updates = reading.mapping(movement.get("updates") or {}, f"{where}: updates")
    deletes = reading.mapping(
        movement.get("soft_deletes") or {}, f"{where}: soft_deletes"
    )
    table = Table(
        name=name,
        description=movement.get("description"),
        primary_key=reading.identifiers(
            movement.get("primary_key"), f"{where}: primary_key"
        ),
        foreign_keys=tuple(
            _read_foreign_key(item, where)
            for item in movement.get("foreign_keys") or []
        ),
        volume=_read_volume(movement.get("volume"), f"{where}: volume"),
        columns=columns,
        update_fraction=_window_fraction(updates, "columns", f"{where}: updates"),
        updates=_read_updates(updates, columns, f"{where}: updates"),
        delete_fraction=_window_fraction(deletes, "column", f"{where}: soft_deletes"),
        deleted_at=deletes.get("column"),
    )
    _check_keys(table, where)
    _check_changes(table, where)
    _check_unique_choices(table, where)
    return table


def _read_volume(value, where: str) -> Volume:
    volume = reading.mapping(value, where)
    reading.known_keys(volume, ("initial", "history", *_RATES, "seasonality"), where)
    rates = [key for key in _RATES if key in volume]
    if len(rates) > 1:
        raise ValueError(f"{where}: give one rate, not {' and '.join(rates)}")
    initial = volume.get("initial", 0)
    if isinstance(initial, bool) or not isinstance(initial, int) or initial < 0:
        raise ValueError(f"{where}: initial must be a number of rows, not {initial!r}")
    if not (initial or rates):
        raise ValueError(f"{where}: give initial, or one of {', '.join(_RATES)}")
    rate, poisson = volume.get(rates[0]) if rates else 0, False
    if isinstance(rate, dict):
        reading.known_keys(rate, ("poisson",), f"{where}: {rates[0]}")
        options = reading.mapping(rate.get("poisson"), f"{where}: {rates[0]}: poisson")
        reading.known_keys(options, ("lam",), f"{where}: {rates[0]}: poisson")
        rate, poisson = options.get("lam"), True
    seasonality = reading.mapping(
        volume.get("seasonality") or {}, f"{where}: seasonality"
    )
    reading.known_keys(seasonality, ("hour_of_day", "weekday"), f"{where}: seasonality")
    return Volume(
        initial=initial,
        history=reading.duration(
            volume.get("history", DEFAULT_HISTORY), f"{where}: history"
        ),
        rate=reading.number(rate, f"{where}: {rates[0] if rates else 'rate'}", low=0),
        per=_RATES[rates[0]] if rates else "day",
        poisson=poisson,
        hour_of_day=_weights(seasonality, "hour_of_day", 24, where),
        weekday=_weights(seasonality, "weekday", 7, where),
    )


def _weights(seasonality: dict, key: str, count: int, where: str) -> tuple[float, ...]:
    if key not in seasonality:
        return ()
    where = f"{where}: seasonality: {key}"
    weights = reading.items(seasonality[key], where)
    if len(weights) != count:
        raise ValueError(f"{where} needs {count} weights, not {len(weights)}")
    return reading.weights(weights, where)


def _read_foreign_key(item, where: str) -> ForeignKey:
    where = f"{where}: foreign_keys"
    reading.known_keys(reading.mapping(item, where), ("columns", "references"), where)
    references = reading.mapping(item.get("references"), f"{where}: references")
    reading.known_keys(references, ("movement", "columns"), f"{where}: references")
    return ForeignKey(
        columns=reading.identifiers(item.get("columns"), f"{where}: columns"),
        table=reading.identifier(
            references.get("movement"), f"{where}: references: movement"
        ),
        references=reading.identifiers(
            references.get("columns"), f"{where}: references: columns"
        ),
    )


def _read_column(item, where: str) -> Column:
    name = reading.identifier(
        reading.mapping(item, f"{where}: a column").get("name"),
        f"{where}: columns: name",
    )
    where = f"{where}, column {name}"
    reading.known_keys(
        item, ("name", "type", "description", "null_fraction", "generator"), where
    )
    try:
        kind = types.parse(item.get("type"))
    except ValueError as error:
        raise ValueError(f"{where}: {error}") from None
    if kind.name not in convert.SUPPORTED or kind.array:
        raise ValueError(f"{where}: synthetic data has no values of the type {kind}")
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


def _choice_options(value, kind, where: str) -> dict:
    where = f"{where}: choice"
    options = reading.mapping(value, where)
    reading.known_keys(options, ("values", "weights"), where)
    values = reading.items(options.get("values"), f"{where}: values")
    weights = options.get("weights", [1] * len(values))
    if len(reading.items(weights, f"{where}: weights")) != len(values):
        raise ValueError(f"{where}: give one weight for each of the values")
    return {
        "values": [_value(item, kind, where) for item in values],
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
    reading.known_keys(options, ("zipf",), f"{where}: reference")
    if "zipf" not in options:
        return {}
    return _OPTIONS["zipf"](options["zipf"], kind, f"{where}: reference")


def _value(value, kind: types.ColumnType, where: str):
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
    "constant": _value,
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
    elif column.generator in ("created_at", "updated_at"):
        allowed = convert.MOMENTS
    if allowed and column.type.name not in allowed:
        raise ValueError(
            f"{where}: the generator {column.generator} is for the types "
            f"{', '.join(allowed)}, not {column.type}"
        )


def _check_keys(table: Table, where: str) -> None:
    foreign = [name for key in table.foreign_keys for name in key.columns]
    for name in (*table.primary_key, *foreign):
        if name not in table.columns:
            raise ValueError(f"{where}: the key column {name} is not in columns")
        column = table.columns[name]
        length = column.type.length or MAX_KEY_LENGTH + 1
        if column.type.name in convert.TEXTS and length > MAX_KEY_LENGTH:
            raise ValueError(
                f"{where}, column {name}: a text key needs a length of at most "
                f"{MAX_KEY_LENGTH}, such as VARCHAR(50)"
            )
    key = [table.columns[name] for name in table.primary_key]
    for column in key:
        if table.is_nullable(column):
            raise ValueError(
                f"{where}, column {column.name}: a primary key is never null"
            )
    if not any(column.generator == "sequence" or column.unique for column in key):
        raise ValueError(
            f"{where}: primary_key needs a column that never repeats, with the "
            "generator sequence or with unique: true"
        )
    if len(set(foreign)) != len(foreign):
        raise ValueError(f"{where}: a column is in two foreign keys")
    for column in table.columns.values():
        if (column.generator == "reference") != (column.name in foreign):
            raise ValueError(
                f"{where}, column {column.name}: the columns of foreign_keys, and only "
                "they, have the generator reference"
            )
    for foreign_key in table.foreign_keys:
        first, *others = (table.columns[name] for name in foreign_key.columns)
        if any(other.options != first.options for other in others):
            raise ValueError(
                f"{where}: the columns {', '.join(foreign_key.columns)} are one foreign "
                "key, so their reference generators must be the same"
            )


def _check_references(table: Table, tables: dict[str, Table]) -> None:
    for key in table.foreign_keys:
        where = f"Movement {table.name}: foreign key ({', '.join(key.columns)})"
        parent = tables.get(key.table)
        if parent is None:
            raise ValueError(f"{where}: there is no movement {key.table!r}")
        if sorted(key.references) != sorted(parent.primary_key) or len(
            key.columns
        ) != len(key.references):
            raise ValueError(
                f"{where}: it must reference the primary key of {parent.name}, "
                f"({', '.join(parent.primary_key)})"
            )
        for name, referenced in zip(key.columns, key.references, strict=True):
            own, other = table.columns[name].type, parent.columns[referenced].type
            if own != other:
                raise ValueError(
                    f"{where}: {name} is {own}, and {parent.name}.{referenced} is {other}"
                )


def _window_fraction(section: dict, other: str, where: str) -> float:
    if not section:
        return 0
    reading.known_keys(section, ("fraction_per_window", other), where)
    if not section.get(other):
        raise ValueError(f"{where}: {other} is required")
    fraction = section.get("fraction_per_window")
    return reading.number(fraction, f"{where}: fraction_per_window", low=0, high=1)


def _read_updates(updates: dict, columns: dict[str, Column], where: str) -> dict:
    found: dict[str, dict | None] = {}
    for name, change in reading.mapping(updates.get("columns") or {}, where).items():
        at = f"{where}: {name}"
        column = columns.get(name)
        if column is None:
            raise ValueError(f"{at} is not in columns")
        if column.generator not in ("faker", "choice", "constant", *NUMERIC):
            raise ValueError(f"{at}: the generator {column.generator} does not change")
        if column.unique:
            raise ValueError(f"{at}: a unique column does not change")
        reading.known_keys(
            reading.mapping(change, at), ("transitions", "regenerate"), at
        )
        if len(change) != 1 or change.get("regenerate", True) is not True:
            raise ValueError(f"{at}: give transitions, or regenerate: true")
        if "regenerate" in change:
            if column.generator == "constant":
                raise ValueError(f"{at}: a constant has no other value to regenerate")
            found[name] = None
            continue
        if (
            column.generator not in ("choice", "constant")
            or column.null_fraction
            or column.type.name == "JSON"
        ):
            raise ValueError(
                f"{at}: transitions are for a choice or a constant that is never null, "
                "nor JSON"
            )
        found[name] = {
            _value(value, column.type, at): [
                _value(target, column.type, at) for target in reading.items(targets, at)
            ]
            for value, targets in reading.mapping(change["transitions"], at).items()
        }
    return found


def _check_changes(table: Table, where: str) -> None:
    if not (table.updates or table.deleted_at):
        return
    if set(table.updates) & set(table.primary_key):
        raise ValueError(f"{where}: updates cannot change the primary key")
    if not any(c.generator == "updated_at" for c in table.columns.values()):
        raise ValueError(
            f"{where}: updates and soft_deletes need a column with the generator "
            "updated_at, which tells an ingestion what changed"
        )
    if table.deleted_at is None:
        return
    column = table.columns.get(table.deleted_at)
    if (
        column is None
        or not column.is_null
        or column.type.name not in convert.MOMENTS
        or column.name in table.updates
    ):
        raise ValueError(
            f"{where}: soft_deletes: column must be a DATE or TIMESTAMP column whose "
            "generator is {constant: null}, and not one of updates"
        )


def _check_unique_choices(table: Table, where: str) -> None:
    for column in table.columns.values():
        if not (column.unique and column.generator == "choice"):
            continue
        values = column.options["values"]
        if len({str(value) for value in values}) != len(values):
            raise ValueError(f"{where}, column {column.name}: a value repeats")
        if table.volume.rate or table.volume.initial > len(values):
            raise ValueError(
                f"{where}, column {column.name}: a unique choice of {len(values)} "
                f"values needs a volume of initial: {len(values)} at most, and no rate"
            )
