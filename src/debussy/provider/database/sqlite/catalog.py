"""What SQLite says of the columns of a query."""

import re

from debussy.core.contracts.types import NativeColumn
from debussy.provider.database import table_columns_of
from debussy.provider.database.sqlite.types import ISO_TYPES

#: A declared type and its parameters: ``DECIMAL(10, 2)``.
_DECLARED = re.compile(r"([^(]*?)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?\s*")
_VIEW = "debussy_describe"


def describe(connection, query: str) -> list[NativeColumn]:
    """The columns of ``query``, which does not run, on a SQLAlchemy ``connection``.

    SQLite gives the declared types of a view's columns, so the query becomes a temporary
    one, which is not in the database's file. A column that is not straight from a table
    has no type.
    """
    run = connection.exec_driver_sql
    read_only = run("PRAGMA query_only").scalar()
    run("PRAGMA query_only = OFF")
    try:
        run(f"CREATE TEMP VIEW {_VIEW} AS {query}")
        try:
            rows = run(f"PRAGMA temp.table_info({_VIEW})").fetchall()
        finally:
            run(f"DROP VIEW temp.{_VIEW}")
    finally:
        run(f"PRAGMA query_only = {read_only}")
    declared = _table_columns(run, query)
    return [
        _column(row[1], *declared.get(row[1].lower(), (row[2], False))) for row in rows
    ]


def _table_columns(run, query: str) -> dict[str, tuple[str, bool]]:
    """The type of each column straight from the query's only table, and if it has nulls.

    A view has neither the nulls nor that a column was declared without a type.
    """
    table, straight = table_columns_of(query)
    if not table:
        return {}
    *schema, name = ('"' + part.replace('"', '""') + '"' for part in table)
    prefix = f"{schema[-1]}." if schema else ""
    rows = run(f"PRAGMA {prefix}table_info({name})").fetchall()
    # The integer key of a table is its row id, never null.
    keys = [row[1] for row in rows if row[5]]
    return {
        row[1].lower(): (
            row[2],
            bool(row[3]) or (keys == [row[1]] and row[2].upper() == "INTEGER"),
        )
        for row in rows
        if straight is None or row[1].lower() in straight
    }


def _column(name: str, declared: str, not_null: bool) -> NativeColumn:
    match = _DECLARED.fullmatch(declared)
    kind, first, second = match.groups() if match else (declared, None, None)
    first, second = (int(n) if n else None for n in (first, second))
    decimal = ISO_TYPES.get(kind.lower()) == "DECIMAL"
    return NativeColumn(
        name=name,
        type=kind or "a column without a type",
        length=None if decimal else first,
        precision=first if decimal else None,
        scale=second if decimal else None,
        nullable=not not_null,
    )
