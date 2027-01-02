"""Writes the parts of a query that every model has, in ISO SQL.

Names are quoted as the warehouse does (``quote``), the only part of the SQL that changes
between them.
"""

import re
from abc import abstractmethod
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from debussy.pipeline.data_transformation.modeling.vault import Source

#: When a raw table loaded a row, and what else orders its loads, when it has them.
LOADED_AT = "_ts_ingestion"
_LOADS = ("_ts_window_start", "_hash_key")


def lines(items: Iterable[str], indent: int) -> str:
    return (",\n" + " " * indent).join(items)


def indented(text: str, indent: int) -> str:
    """``text``, whose lines after the first begin ``indent`` spaces further."""
    return text.replace("\n", "\n" + " " * indent)


@dataclass(frozen=True)
class SqlWriter:
    """Writes SQL for a warehouse.

    ``raw`` is the schema of the raw tables, and ``quote`` the character that the
    warehouse has around a name.
    """

    raw: str
    quote: str

    @abstractmethod
    def tables(self) -> dict[str, str]:
        """The name of each table of the model -> its ``SELECT``."""

    def name(self, name: str) -> str:
        quote = self.quote
        return f"{quote}{name.replace(quote, quote * 2)}{quote}"

    def table(self, source: Source) -> str:
        plain = re.fullmatch(r"\w+", source.name)
        return f"{self.raw}.{source.name if plain else self.name(source.name)}"

    def aliased(self, columns: Mapping[str, str]) -> list[str]:
        return [
            self.name(old) if new == old else f"{self.name(old)} AS {self.name(new)}"
            for new, old in columns.items()
        ]

    def versions(self, source: Source, last_first: bool = False) -> str:
        """The order of the versions of a row, of a raw table.

        The source's own time comes first: loading an old day again does not make its
        rows the newest. A version without that time is older than the ones with it.
        """
        order = []
        if source.updated_at:
            updated_at = self.name(source.updated_at)
            order = [f"CASE WHEN {updated_at} IS NULL THEN 0 ELSE 1 END", updated_at]
        order += [LOADED_AT, *(column for column in _LOADS if source.has(column))]
        return ", ".join(f"{column} DESC" if last_first else column for column in order)

    def last(
        self, table: str, key: Iterable[str], columns: Iterable[str], order: str
    ) -> str:
        """The first row of each ``key``, in ``order``, of a table that has several."""
        names = [self.name(column) for column in columns]
        partition = ", ".join(self.name(column) for column in key)
        return f"""\
(
  SELECT {", ".join(names)}
  FROM (
    SELECT
      {lines(names, 6)},
      ROW_NUMBER() OVER (
        PARTITION BY {partition}
        ORDER BY {order}
      ) AS from_last
    FROM {table}
  ) versions
  WHERE from_last = 1
)"""  # noqa: S608
