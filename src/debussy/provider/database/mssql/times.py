"""Reads the seventh digit of SQL Server's fractional seconds.

``TIME``, ``DATETIME2`` and ``DATETIMEOFFSET`` have seven digits by default. The Python
drivers return them as ``datetime``, which has six, so the last one is gone before the
engine sees the row. SQL Server can return those columns as text instead, without a change
to the extraction query: ``EXECUTE ... WITH RESULT SETS`` converts the columns of a result.
"""

import logging
from collections.abc import Callable, Collection

from debussy.core.contracts import types

log = logging.getLogger(__name__)

#: The SQL Server types with fractional seconds.
_TIMES = ("time", "datetime2", "datetimeoffset")
#: Longer than any of them as text, ``9999-12-31 23:59:59.9999999 +14:00``.
_TEXT = "VARCHAR(40)"
#: The columns of a query, without running it (SQL Server 2012 and later).
_DESCRIBE = (
    "SELECT name, system_type_name, collation_name, scale "
    "FROM sys.dm_exec_describe_first_result_set({query}, NULL, 0) "
    "ORDER BY column_ordinal"
)


def literal(text: str) -> str:
    """``text`` as a SQL Server string."""
    return "N'" + text.replace("'", "''") + "'"


def _identifier(name: str) -> str:
    return "[" + name.replace("]", "]]") + "]"


def exact_times(execute: Callable, query: str, columns: Collection[str]) -> str:
    """The SQL that runs ``query`` with its times of seven digits in ``columns`` as text.

    ``execute`` runs a SQL text and returns its rows. The other columns with seven digits
    lose the last one, with a warning. ``query`` is returned as it is when it has none of
    ``columns``, or when SQL Server cannot describe it, such as one that reads a temporary
    table.
    """
    try:
        described = [
            tuple(row) for row in execute(_DESCRIBE.format(query=literal(query)))
        ]
    except Exception as error:
        log.warning("SQL Server did not describe the query: %s", type(error).__name__)
        described = []
    if not described or any(
        name is None or kind is None for name, kind, *_ in described
    ):
        if columns:
            log.warning(
                "SQL Server cannot return %s as text: name every column of the query, "
                "or cast these to text in it, to keep the seventh digit of the seconds",
                ", ".join(sorted(columns)),
            )
        return query
    finer = [
        name
        for name, kind, _, scale in described
        if kind.split("(")[0] in _TIMES and (scale or 0) > types.MICROSECONDS
    ]
    lost = [name for name in finer if name not in columns]
    if lost:
        log.warning(
            "SQL Server has seven digits of fractional seconds in %s, and the last one "
            "is lost. To keep it, declare the column with them, as TIMESTAMP(7), on a "
            "warehouse that holds them",
            ", ".join(lost),
        )
    if len(lost) == len(finer):
        return query
    kept = set(finer) - set(lost)
    results = ", ".join(
        f"{_identifier(name)} "
        + (_TEXT if name in kept else kind)
        + (f" COLLATE {collation}" if collation and name not in kept else "")
        + " NULL"
        for name, kind, collation, _ in described
    )
    return f"EXECUTE sp_executesql {literal(query)} WITH RESULT SETS (({results}))"
