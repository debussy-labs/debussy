"""What the warehouse file has, to read only."""

from collections.abc import Iterable

from debussy.core.contracts.rows import Rows, first_rows
from debussy.provider.cloud.nocloud import default_warehouse_path, warehouse_path
from debussy.provider.cloud.nocloud.duckdb.connection import (
    METADATA_TABLE,
    attached_catalog,
    connect,
    quote,
)


def _exists() -> bool:
    return (warehouse_path() or default_warehouse_path()).exists()


def tables(catalog: str, schemas: list[str], connection_id=None) -> list[str]:
    """The tables and the views of the file, in every schema.

    A missing file has none (and is not created).
    """
    if not _exists():
        return []
    with connect(read_only=True) as connection:
        found = connection.execute(
            "SELECT table_schema, table_name FROM information_schema.tables "
            "WHERE table_catalog = ? ORDER BY ALL",
            [attached_catalog()],
        ).fetchall()
    return [
        f"{_name(schema)}.{_name(table)}"
        for schema, table in found
        if f"{schema}.{table}" != METADATA_TABLE
    ]


def columns(
    tables: Iterable[str], connection_id=None
) -> dict[str, list[tuple[str, str]]]:
    """The names and the types of the columns of each of ``tables``."""
    with connect(read_only=True) as connection:
        return {
            table: [
                (name, kind.lower())
                for name, kind, *_ in connection.execute(f"DESCRIBE {table}").fetchall()
            ]
            for table in tables
        }


def _name(name: str) -> str:
    """``name`` in a query, with quotes only when it is not a plain one."""
    plain = name.isascii() and name.isidentifier() and name.islower()
    return name if plain else quote(name)


def read(query: str, limit: int, connection_id=None) -> Rows:
    """The first rows of ``query``, a single ``SELECT``."""
    from duckdb import StatementType

    if not _exists():
        raise ValueError("The warehouse has no data yet: run a pipeline first")
    with connect(read_only=True) as connection:
        # The file is read-only, but a COPY could still write another one.
        kinds = [found.type for found in connection.extract_statements(query)]
        if kinds != [StatementType.SELECT]:
            raise ValueError("Only one SELECT can run here")
        return first_rows(connection.execute(query), limit)
