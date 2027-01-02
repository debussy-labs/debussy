"""The first rows of a query, for a person to see."""

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Rows:
    columns: list[str]
    rows: list[tuple]
    #: Whether the query has more rows than these.
    more: bool = False


def first_rows(cursor: Any, limit: int) -> Rows:
    """The first ``limit`` rows of the query that a DB-API ``cursor`` ran."""
    columns = [str(column[0]) for column in cursor.description]
    return cut_rows(columns, cursor.fetchmany(limit + 1), limit)


def cut_rows(columns: Iterable[str], rows: Iterable[Iterable], limit: int) -> Rows:
    """``rows``, which were read with one more than ``limit``."""
    found = [tuple(row) for row in rows]
    return Rows(list(columns), found[:limit], len(found) > limit)
