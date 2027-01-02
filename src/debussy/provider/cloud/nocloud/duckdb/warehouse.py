"""The warehouse actions on DuckDB.

A database file stands in for a cloud warehouse, so pipelines run on a laptop or in CI.

This module is the one ``WAREHOUSES`` names (``debussy.provider.cloud.nocloud``):
one function per ``warehouse.*`` action
(``debussy.core.contracts.actions.warehouse``), taking its neutral params,
plus the schema functions of ``debussy env check`` and ``create``. Tables
live in ``tables``, loads, queries and extracts in ``jobs``, and the
connection to the file in ``connection``.

The SQL of a query is written in DuckDB's dialect, and names tables
``<schema>.<table>`` or ``<catalog>.<schema>.<table>``. DuckDB comes with
the ``nocloud`` extra: ``pip install "debussy[nocloud]"``.
"""

from debussy.provider.cloud.nocloud import default_warehouse_path, warehouse_path
from debussy.provider.cloud.nocloud.duckdb.browse import columns, read, tables
from debussy.provider.cloud.nocloud.duckdb.connection import (
    attached_catalog,
    connect,
    quote,
)
from debussy.provider.cloud.nocloud.duckdb.jobs import extract, load, query
from debussy.provider.cloud.nocloud.duckdb.tables import (
    create_table,
    update_table,
)
from debussy.provider.cloud.nocloud.duckdb.types import column_type

__all__ = [
    "attached_catalog",
    "column_type",
    "columns",
    "connect",
    "create_schema",
    "create_table",
    "extract",
    "load",
    "query",
    "read",
    "schema_exists",
    "tables",
    "update_table",
]


#: ``debussy env check`` shows schemas without the catalog: the file is it.
QUALIFIED_SCHEMAS = False


def schema_exists(catalog: str, schema: str, connection_id=None, location=None) -> bool:
    """Whether the schema exists in the DuckDB file.

    ``catalog`` is ignored: the file is the catalog. A missing file has no schemas (and
    is not created).
    """
    if not (warehouse_path() or default_warehouse_path()).exists():
        return False
    with connect() as connection:
        row = connection.execute(
            "SELECT 1 FROM information_schema.schemata "
            "WHERE catalog_name = ? AND schema_name = ?",
            [attached_catalog(), schema],
        ).fetchone()
    return row is not None


def create_schema(catalog: str, schema: str, connection_id=None, location=None) -> str:
    """Create the schema in the DuckDB file (and the file, if missing)."""
    with connect() as connection:
        connection.execute(f"CREATE SCHEMA IF NOT EXISTS {quote(schema)}")
    return schema
