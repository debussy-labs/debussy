"""The order of the movements of a ``sql_transformation``, found in their SQL.

A movement runs after the ones that write the tables its SQL names. The SQL is in the
warehouse's own dialect and is not parsed: names are looked for outside strings and
comments, so a table read through a view needs ``depends_on``.
"""

import re
from collections.abc import Iterable, Sequence
from graphlib import CycleError, TopologicalSorter

from debussy.pipeline.data_transformation.movement_parameters import (
    SqlMovementParameters,
)

#: A table as ``destination_table`` names it: ``<schema>.<table>``, with or without the
#: catalog.
_TABLE = re.compile(r"(?:[\w-]+\.)?[\w$-]+\.[\w$-]+")

_QUOTED = r'"(?:[^"]|"")+"|`[^`]+`'
#: How a string is read: the standard way, and with backslashes, as some warehouses do.
_STRINGS = (r"'(?:[^']|'')*'", r"'(?:[^'\\]|\\.)*'")
#: ``#`` starts a comment in some dialects; in others, it is in names and operators.
_COMMENT = r"--[^\n]*|/\*.*?(?:\*/|$)|(?<![\w$])#(?![\d>-])[^\n]*"

_PLAIN = r"[^\W\d][\w$]*"
#: A name with its schema. Only a catalog may have hyphens without quotes.
_QUALIFIED = re.compile(
    rf"(?:{_QUOTED}|{_PLAIN}(?:-[\w$]+)*)(?:\s*\.\s*(?:{_QUOTED}|{_PLAIN}))*"
)
_PART = re.compile(rf"{_QUOTED}|[^\s.]+")
#: A name without its schema, where a table goes.
_UNQUALIFIED = re.compile(
    rf"\b(?:FROM|JOIN)\s+(?P<name>{_QUOTED}|{_PLAIN})(?!\s*[.(]|[\w$-])", re.IGNORECASE
)
#: The name of a ``WITH`` query: ``name AS (`` or ``name (columns) AS (``.
_WITH_NAME = re.compile(
    rf"(?P<name>{_QUOTED}|{_PLAIN})\s*(?:\([^()]*\)\s*)?\bAS\s*"
    r"(?:(?:NOT\s+)?MATERIALIZED\s*)?\(",
    re.IGNORECASE,
)


def table_key(table: str, catalog: str) -> tuple[str, ...]:
    """The catalog, schema and name of ``table``, in lower case.

    ``catalog`` is the one of a table named without it.
    """
    if not isinstance(table, str) or not _TABLE.fullmatch(table):
        raise ValueError(
            f"destination_table must be <schema>.<table>, or "
            f"<catalog>.<schema>.<table>, not {table!r}"
        )
    parts = tuple(table.lower().split("."))
    return parts if len(parts) == 3 else (catalog.lower(), *parts)


def _code(sql: str, string: str) -> str:
    """``sql`` without its comments and its strings, which ``string`` matches."""
    return re.sub(
        rf"(?P<name>{_QUOTED})|{string}|{_COMMENT}",
        lambda match: match["name"] or " ",
        sql,
        flags=re.DOTALL,
    )


def _parts(name: str) -> tuple[str, ...]:
    """The parts of a name, in lower case and without quotes."""
    parts: list[str] = []
    for part in _PART.findall(name):
        if part.startswith("`"):
            parts += part.strip("`").split(".")
        else:
            parts.append(part.strip('"'))
    return tuple(part.lower() for part in parts)


def table_references(sql: str) -> set[tuple[str, ...]]:
    """The names with a schema in ``sql``, as their parts: tables, and also columns.

    A string that reads differently with backslashes is read both ways, so a table is
    not missed.
    """
    return {
        parts
        for string in _STRINGS
        for match in _QUALIFIED.finditer(_code(sql, string))
        if len(parts := _parts(match[0])) > 1
    }


def names_without_schema(sql: str) -> set[str]:
    """The tables ``sql`` names without a schema, but for its ``WITH`` queries."""
    code = _code(sql, _STRINGS[0])
    queries = {_parts(match["name"])[0] for match in _WITH_NAME.finditer(code)}
    names = {
        parts[0]
        for match in _UNQUALIFIED.finditer(code)
        if len(parts := _parts(match["name"])) == 1
    }
    return names - queries


def tables_without_schema(
    movements: Sequence[SqlMovementParameters], catalog: str
) -> list[tuple[str, str]]:
    """The movements whose SQL names a table of the pipeline without its schema.

    They are (movement, ``destination_table``) pairs.
    """
    tables: dict[str, list[str]] = {}
    for movement in movements:
        name = table_key(movement.destination_table, catalog)[-1]
        tables.setdefault(name, []).append(movement.destination_table)
    return [
        (movement.name, table)
        for movement in movements
        for name in sorted(names_without_schema(movement.query))
        for table in tables.get(name, [])
    ]


def _upstream(
    movement: SqlMovementParameters, writers: dict[tuple[str, ...], str]
) -> set[str]:
    """The movements that ``movement`` runs after."""
    references = table_references(movement.query)
    # A reference with two parts has no catalog: it is the pipeline's.
    return set(movement.depends_on) | {
        writer
        for table, writer in writers.items()
        if table in references or table[1:] in references
    }


def movement_dependencies(
    movements: Iterable[SqlMovementParameters], catalog: str
) -> dict[str, list[str]]:
    """Each movement, after the ones it depends on -> the ones it depends on."""
    movements = list(movements)
    names = [movement.name for movement in movements]
    writers: dict[tuple[str, ...], str] = {}
    for movement in movements:
        if names.count(movement.name) > 1:
            raise ValueError(f"Two movements are named {movement.name}")
        try:
            table = table_key(movement.destination_table, catalog)
        except ValueError as error:
            raise ValueError(f"Movement {movement.name}: {error}") from None
        if table in writers:
            raise ValueError(
                f"Movements {writers[table]} and {movement.name} write the same table, "
                f"{movement.destination_table}"
            )
        writers[table] = movement.name
    upstream = {}
    for movement in movements:
        unknown = sorted(set(movement.depends_on) - set(names))
        if unknown:
            raise ValueError(
                f"Movement {movement.name}: depends_on names no movement of the "
                f"pipeline: {', '.join(unknown)}"
            )
        found = _upstream(movement, writers)
        if movement.name in found:
            raise ValueError(
                f"Movement {movement.name} depends on itself: it cannot read "
                f"{movement.destination_table}, the table it writes"
            )
        upstream[movement.name] = [name for name in names if name in found]
    try:
        order = list(TopologicalSorter(upstream).static_order())
    except CycleError as error:
        raise ValueError(
            "The movements depend on each other in a cycle, each one before the next: "
            + " -> ".join(error.args[1])
        ) from None
    return {name: upstream[name] for name in order}
