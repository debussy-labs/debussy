"""The ``SELECT`` of each table of a data vault, in ISO SQL.

Every table is built again from the raw ones, which keep each version of a row that was
loaded, so a query depends on no other run. Names are quoted as the warehouse does
(``quote``), the only part of the SQL that changes between them.
"""

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from debussy.pipeline.data_transformation.modeling.vault import (
    DataVault,
    Link,
    ReferenceTable,
    Satellite,
    Source,
    key_column,
)

#: When a raw table loaded a row, and what else orders its loads, when it has them.
_LOADED_AT = "_ts_ingestion"
_LOADS = ("_ts_window_start", "_hash_key")


def _lines(items: Iterable[str], indent: int) -> str:
    return (",\n" + " " * indent).join(items)


@dataclass(frozen=True)
class VaultSql:
    """Writes the SQL of the tables of ``vault``.

    ``raw`` is the schema of the raw tables, and ``quote`` the character that the
    warehouse has around a name.
    """

    vault: DataVault
    raw: str
    quote: str

    def tables(self) -> dict[str, str]:
        """The name of each table -> its ``SELECT``."""
        vault = self.vault
        return {
            **{f"hub_{key}": self.hub(key) for key in vault.hubs},
            **{f"link_{name}": self.link(link) for name, link in vault.links.items()},
            **{
                f"sat_{name}": self.satellite(satellite)
                for name, satellite in vault.satellites.items()
            },
            **{
                f"ref_{name}": self.reference_table(table)
                for name, table in vault.reference_tables.items()
            },
        }

    # -- the parts ---------------------------------------------------------
    def _name(self, name: str) -> str:
        quote = self.quote
        return f"{quote}{name.replace(quote, quote * 2)}{quote}"

    def _table(self, source: Source) -> str:
        plain = re.fullmatch(r"\w+", source.name)
        return f"{self.raw}.{source.name if plain else self._name(source.name)}"

    def _keys(self, source: Source, keys: Iterable[str]) -> list[str]:
        """The business keys as the vault names them, of a raw table."""
        return self._aliased({key_column(key): source.keys[key] for key in keys})

    def _aliased(self, columns: Mapping[str, str]) -> list[str]:
        return [
            self._name(old) if new == old else f"{self._name(old)} AS {self._name(new)}"
            for new, old in columns.items()
        ]

    def _versions(self, source: Source, last_first: bool = False) -> str:
        """The order of the versions of a row, of a raw table.

        The source's own time comes first: loading an old day again does not make its
        rows the newest. A version without that time is older than the ones with it.
        """
        order = []
        if source.updated_at:
            updated_at = self._name(source.updated_at)
            order = [f"CASE WHEN {updated_at} IS NULL THEN 0 ELSE 1 END", updated_at]
        order += [_LOADED_AT, *(column for column in _LOADS if source.has(column))]
        return ", ".join(f"{column} DESC" if last_first else column for column in order)

    def _record_source(self, source: Source) -> str:
        """The column that says which raw table a row came from."""
        name = source.name.replace("'", "''")
        return f"'{name}' AS record_source"

    # -- the tables --------------------------------------------------------
    def hub(self, key: str) -> str:
        """Each value of a business key, with the first time a source had it."""
        column = self._name(key_column(key))
        sources = "\n    UNION ALL\n".join(
            f"    SELECT {self._keys(source, [key])[0]}, {_LOADED_AT} AS load_date, "  # noqa: S608
            f"{self._record_source(source)}\n    FROM {self._table(source)}"
            for source in self.vault.hubs[key]
        )
        return f"""\
SELECT {column}, load_date, record_source
FROM (
  SELECT
    {column},
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY {column} ORDER BY load_date, record_source
    ) AS seen
  FROM (
{sources}
  ) sources
  WHERE {column} IS NOT NULL
) keys_seen
WHERE seen = 1"""  # noqa: S608

    def link(self, link: Link) -> str:
        """Each combination of keys, with the first time the source had it.

        With driving keys, ``is_current`` marks the combination that they have now, which
        may be one that they had before.
        """
        keys = [self._name(key_column(key)) for key in link.keys]
        loaded = [*self._keys(link.source, link.keys), f"{_LOADED_AT} AS load_date"]
        current = []
        if link.driving:
            driving = ", ".join(
                self._name(link.source.keys[key]) for key in link.driving
            )
            loaded.append(
                f"ROW_NUMBER() OVER (\n      PARTITION BY {driving}\n"
                f"      ORDER BY {self._versions(link.source, last_first=True)}\n"
                "    ) AS from_last"
            )
            current = [
                "CASE WHEN MIN(from_last) = 1 THEN TRUE ELSE FALSE END AS is_current"
            ]
        selected = [
            *keys,
            "MIN(load_date) AS load_date",
            *current,
            self._record_source(link.source),
        ]
        present = " AND ".join(f"{key} IS NOT NULL" for key in keys)
        return f"""\
SELECT
  {_lines(selected, 2)}
FROM (
  SELECT
    {_lines(loaded, 4)}
  FROM {self._table(link.source)}
) loaded
WHERE {present}
GROUP BY {", ".join(keys)}"""  # noqa: S608

    def satellite(self, satellite: Satellite) -> str:
        """A row each time a column of the satellite changes.

        A version is compared with the one before, so a value that goes back to what it
        was is a version too. ``version_number`` counts them, from 1.
        """
        source = satellite.source
        keys = [self._name(key_column(key)) for key in satellite.keys]
        columns = [self._name(column) for column in satellite.columns]
        times = ["load_date", *(["source_updated_at"] if source.updated_at else [])]
        loaded = [
            *self._keys(source, satellite.keys),
            f"{_LOADED_AT} AS load_date",
            *(
                [f"{self._name(source.updated_at)} AS source_updated_at"]
                if source.updated_at
                else []
            ),
            *self._aliased(satellite.columns),
        ]
        partition = ", ".join(self._name(source.keys[key]) for key in satellite.keys)
        order = self._versions(source)
        loaded.append(
            f"ROW_NUMBER() OVER (\n      PARTITION BY {partition}\n"
            f"      ORDER BY {order}\n    ) AS load_number"
        )
        by_load = f"PARTITION BY {', '.join(keys)} ORDER BY load_number"
        before = [
            f"LAG({column}) OVER ({by_load}) AS _before_{number}"
            for number, column in enumerate(columns, start=1)
        ]
        same = "\n    AND ".join(
            f"({column} = _before_{number} OR ({column} IS NULL AND _before_{number} IS NULL))"
            for number, column in enumerate(columns, start=1)
        )
        return f"""\
SELECT
  {_lines([*keys, *times, *columns], 2)},
  ROW_NUMBER() OVER ({by_load}) AS version_number,
  {self._record_source(source)}
FROM (
  SELECT
    {_lines([*keys, *times, *columns, "load_number", *before], 4)}
  FROM (
    SELECT
      {_lines((item.replace(chr(10), chr(10) + "  ") for item in loaded), 6)}
    FROM {self._table(source)}
  ) loaded
  WHERE {" AND ".join(f"{key} IS NOT NULL" for key in keys)}
) compared
WHERE load_number = 1
  OR CASE WHEN {same}
    THEN 0 ELSE 1 END = 1"""  # noqa: S608

    def reference_table(self, table: ReferenceTable) -> str:
        """The last version of each row."""
        key = self._name(table.key)
        columns = [key, *(self._name(column) for column in table.columns)]
        return f"""\
SELECT
  {_lines(columns, 2)}
FROM (
  SELECT
    {_lines([key, *self._aliased(table.columns)], 4)},
    ROW_NUMBER() OVER (
      PARTITION BY {key}
      ORDER BY {self._versions(table.source, last_first=True)}
    ) AS from_last
  FROM {self._table(table.source)}
  WHERE {key} IS NOT NULL
) versions
WHERE from_last = 1"""  # noqa: S608
