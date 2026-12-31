"""The ``SELECT`` of each table of a data vault.

Every table is built again from the raw ones, which keep each version of a row that was
loaded, so a query depends on no other run.
"""

from collections.abc import Iterable
from dataclasses import dataclass

from debussy.pipeline.data_transformation.modeling.sql import (
    LOADED_AT,
    SqlWriter,
    indented,
    lines,
)
from debussy.pipeline.data_transformation.modeling.vault import (
    DataVault,
    Link,
    ReferenceTable,
    Satellite,
    Source,
    key_column,
)


@dataclass(frozen=True)
class VaultSql(SqlWriter):
    """Writes the SQL of the tables of ``vault``."""

    vault: DataVault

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

    def keys(self, source: Source, keys: Iterable[str]) -> list[str]:
        """The business keys as the vault names them, of a raw table."""
        return self.aliased({key_column(key): source.keys[key] for key in keys})

    def _record_source(self, source: Source) -> str:
        """The column that says which raw table a row came from."""
        name = source.name.replace("'", "''")
        return f"'{name}' AS record_source"

    # -- the tables --------------------------------------------------------
    def hub(self, key: str) -> str:
        """Each value of a business key, with the first time a source had it."""
        column = self.name(key_column(key))
        sources = "\n    UNION ALL\n".join(
            f"    SELECT {self.keys(source, [key])[0]}, {LOADED_AT} AS load_date, "  # noqa: S608
            f"{self._record_source(source)}\n    FROM {self.table(source)}"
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
        keys = [self.name(key_column(key)) for key in link.keys]
        loaded = [*self.keys(link.source, link.keys), f"{LOADED_AT} AS load_date"]
        current = []
        if link.driving:
            driving = ", ".join(
                self.name(link.source.keys[key]) for key in link.driving
            )
            loaded.append(
                f"ROW_NUMBER() OVER (\n      PARTITION BY {driving}\n"
                f"      ORDER BY {self.versions(link.source, last_first=True)}\n"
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
  {lines(selected, 2)}
FROM (
  SELECT
    {lines(loaded, 4)}
  FROM {self.table(link.source)}
) loaded
WHERE {present}
GROUP BY {", ".join(keys)}"""  # noqa: S608

    def satellite(self, satellite: Satellite) -> str:
        """A row each time a column of the satellite changes.

        A version is compared with the one before, so a value that goes back to what it
        was is a version too. ``version_number`` counts them, from 1.
        """
        source = satellite.source
        keys = [self.name(key_column(key)) for key in satellite.keys]
        columns = [self.name(column) for column in satellite.columns]
        times = ["load_date", *(["source_updated_at"] if source.updated_at else [])]
        loaded = [
            *self.keys(source, satellite.keys),
            f"{LOADED_AT} AS load_date",
            *(
                [f"{self.name(source.updated_at)} AS source_updated_at"]
                if source.updated_at
                else []
            ),
            *self.aliased(satellite.columns),
        ]
        partition = ", ".join(self.name(source.keys[key]) for key in satellite.keys)
        order = self.versions(source)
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
  {lines([*keys, *times, *columns], 2)},
  ROW_NUMBER() OVER ({by_load}) AS version_number,
  {self._record_source(source)}
FROM (
  SELECT
    {lines([*keys, *times, *columns, "load_number", *before], 4)}
  FROM (
    SELECT
      {lines((indented(item, 2) for item in loaded), 6)}
    FROM {self.table(source)}
  ) loaded
  WHERE {" AND ".join(f"{key} IS NOT NULL" for key in keys)}
) compared
WHERE load_number = 1
  OR CASE WHEN {same}
    THEN 0 ELSE 1 END = 1"""  # noqa: S608

    def reference_table(self, table: ReferenceTable) -> str:
        """The last version of each row."""
        key = self.name(table.key)
        columns = [key, *(self.name(column) for column in table.columns)]
        return f"""\
SELECT
  {lines(columns, 2)}
FROM (
  SELECT
    {lines([key, *self.aliased(table.columns)], 4)},
    ROW_NUMBER() OVER (
      PARTITION BY {key}
      ORDER BY {self.versions(table.source, last_first=True)}
    ) AS from_last
  FROM {self.table(table.source)}
  WHERE {key} IS NOT NULL
) versions
WHERE from_last = 1"""  # noqa: S608
