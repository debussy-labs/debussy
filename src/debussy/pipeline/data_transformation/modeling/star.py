"""A dimensional model as its YAML declares it: dimensions and facts, and their tables."""

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from debussy.pipeline.data_transformation.modeling import declaration
from debussy.pipeline.data_transformation.modeling.vault import (
    Source,
    definition_folders,
    raw_table,
)

#: The keys of the YAML that declare the model.
KEYS = (
    "data_vault",
    "sources",
    "dimensions",
    "facts",
    "updated_at",
    "table_definitions",
    "prefix",
    "dataset",
)
#: What each of the two ways has, to read from.
_OVER_VAULT = ("key", "through")
_OVER_TABLES = ("from",)


@dataclass(frozen=True)
class SourceTable:
    """A table with one row for each ``key``, or a raw one, with the versions of each.

    ``references`` has its foreign keys -> the source that each one names.
    """

    name: str
    table: str
    key: str
    references: Mapping[str, str]
    raw: Source | None = None


@dataclass(frozen=True)
class Expression:
    """A column of the model: the first that is not null of ``columns``, or ``sql``.

    ``columns`` are pairs of a table of the model and a column of it.
    """

    columns: tuple[tuple[str, str], ...] = ()
    sql: str | None = None


@dataclass(frozen=True)
class Dimension:
    """``start`` is its business key in the vault, or the source it is read from."""

    name: str
    start: str
    columns: Mapping[str, Expression]
    through: tuple[str, ...] = ()


@dataclass(frozen=True)
class Fact(Dimension):
    """One row for each key of ``start``.

    ``dimensions`` are the names of the ones it points to, and ``keys`` other business
    keys of the vault that it has.
    """

    dimensions: tuple[str, ...] = ()
    keys: tuple[str, ...] = ()
    where: str | None = None


@dataclass(frozen=True)
class DimensionalModel:
    """The model, over ``sources``, or over a data vault when there are none."""

    dimensions: Mapping[str, Dimension]
    facts: Mapping[str, Fact]
    sources: Mapping[str, SourceTable] = field(default_factory=dict)

    @classmethod
    def load(cls, values: Mapping, folder: Path, raw_dataset: str):
        """The model that ``values``, the keys of the YAML, declare."""
        over_vault = values.get("data_vault") is not None
        if over_vault == bool(values.get("sources")):
            raise ValueError("give a data_vault, or sources")
        for key in ("updated_at", "table_definitions"):
            if over_vault and values.get(key) is not None:
                raise ValueError(f"{key} is of the data vault: it has no use here")
        start = _OVER_VAULT if over_vault else _OVER_TABLES
        dimensions = {
            name: Dimension(name, **_table(f"dimensions.{name}", item, start))
            for name, item in declaration.section(values, "dimensions").items()
        }
        facts = {
            name: _fact(name, item, start, dimensions)
            for name, item in declaration.section(values, "facts").items()
        }
        if not dimensions and not facts:
            raise ValueError("give dimensions, facts or both")
        return cls(dimensions, facts, _sources(values, folder, raw_dataset))


def _sources(values: Mapping, folder: Path, raw_dataset: str) -> dict[str, SourceTable]:
    folders = definition_folders(values, folder)
    items = declaration.section(values, "sources")
    sources = {}
    for name, item in items.items():
        where = f"sources.{name}"
        given = declaration.fields(
            item, where, ("table", "key"), ("references", "updated_at")
        )
        table = declaration.text(given["table"], f"{where}.table")
        key = declaration.text(given["key"], f"{where}.key")
        references = declaration.section(
            given, "references", f"{where}.", any_name=True
        )
        for column, target in references.items():
            declaration.one_of(target, items, f"{where}.references.{column}")
        dataset, _, last = table.rpartition(".")
        raw = None
        if not dataset or dataset.lower() == raw_dataset.lower():
            updated_at = given.get("updated_at", values.get("updated_at"))
            raw = raw_table(last, {}, updated_at, folders, where)
            for column in (key, *references):
                raw.check(column, where)
        elif given.get("updated_at") is not None:
            raise ValueError(
                f"{where}: updated_at is for a raw table, which has several versions "
                f"of a row. {table} has to have one row for each {key}"
            )
        sources[name] = SourceTable(name, table, key, references, raw)
    return sources


def _table(where: str, item, start: Sequence[str], more: Sequence[str] = ()) -> dict:
    """What a dimension and a fact have, and the values of ``more`` as they are."""
    if isinstance(item, dict) and "history" in item:
        raise ValueError(
            f"{where}: history is not supported yet: a dimension has the current values"
        )
    values = declaration.fields(item, where, start[:1], (*start[1:], "columns", *more))
    return {
        "start": declaration.text(values[start[0]], f"{where}.{start[0]}"),
        "through": declaration.names(values.get("through") or [], f"{where}.through"),
        "columns": _columns(values.get("columns"), f"{where}.columns"),
        **{key: values.get(key) for key in more},
    }


def _fact(name: str, item, start: Sequence[str], known: Mapping) -> Fact:
    where = f"facts.{name}"
    more = ["dimensions", "where", *(["keys"] if start == _OVER_VAULT else [])]
    values = _table(where, item, start, more)
    for key in ("dimensions", "keys"):
        values[key] = declaration.names(values.get(key) or [], f"{where}.{key}")
    for dimension in values["dimensions"]:
        declaration.one_of(dimension, known, f"{where}.dimensions")
    if values["where"] is not None:
        declaration.text(values["where"], f"{where}.where")
    return Fact(name, **values)


def _columns(value, where: str) -> dict[str, Expression]:
    """``{new name: column}``, or a list of columns that keep their names."""
    if isinstance(value, list):
        names = [_column(item, where) for item in declaration.names(value, where)]
        if len({column for _, column in names}) < len(names):
            raise ValueError(
                f"{where}: two columns have one name: give {{name: column}}"
            )
        return {column: Expression(((table, column),)) for table, column in names}
    return {
        name: _expression(item, f"{where}.{name}")
        for name, item in declaration.section({"columns": value}, "columns").items()
    }


def _expression(value, where: str) -> Expression:
    if isinstance(value, dict):
        sql = declaration.fields(value, where, ("sql",))["sql"]
        return Expression(sql=declaration.text(sql, f"{where}.sql"))
    columns = [value] if isinstance(value, str) else declaration.names(value, where)
    if not columns:
        raise ValueError(f"{where} is empty")
    return Expression(tuple(_column(column, where) for column in columns))


def _column(value: str, where: str) -> tuple[str, str]:
    match = re.fullmatch(r"(\w+)\.(.+)", value)
    if not match:
        raise ValueError(
            f"{where}: {value!r} must be <table>.<column>, or {{sql: <expression>}}"
        )
    return match[1], match[2]
