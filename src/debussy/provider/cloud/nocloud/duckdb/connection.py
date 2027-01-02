"""The connection to the DuckDB warehouse file, and the SQL helpers the actions share.

The helpers are the catalog the file is attached under, quoting, table names, and local
paths for storage URIs.

A table ``<catalog>.<schema>.<table>`` is the DuckDB table
``<schema>.<table>`` of the file, attached under the environment's catalog.
The file is ``DEBUSSY__NOCLOUD__WAREHOUSE``; storage URIs go through the
storage root (``debussy.provider.cloud.nocloud.local_uri``).
"""

import logging
import os
import time
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from debussy.core.contracts.actions import warehouse as actions
from debussy.core.local import WINDOWS, system_path
from debussy.provider.cloud.nocloud import (
    STORAGE_ROOT_VARIABLE,
    default_warehouse_path,
    local_uri,
    warehouse_path,
)

log = logging.getLogger(__name__)

#: Table metadata DuckDB has no place for: the time partitioning.
METADATA_TABLE = "main._debussy_tables"


#: The variable with the environment's catalog, the first level of table names
#: (``debussy.core.config.environment``).
CATALOG_VARIABLE = "DEBUSSY__CATALOG"
#: The catalog when the environment gives none.
DEFAULT_CATALOG = "local"
#: The seconds to wait for a file that another process has open: a task of another run may
#: take minutes, and who reads is a person in front of a screen.
WRITE_WAIT, READ_WAIT = 600.0, 30.0
_TRY_AGAIN = 0.1
#: Catalog names DuckDB keeps for itself.
RESERVED_CATALOGS = frozenset({"memory", "system", "temp", "main"})


def attached_catalog() -> str:
    """The name the warehouse file is attached under: the environment's catalog.

    So a query can name a table ``<catalog>.<schema>.<table>`` as the pipeline builds it
    (``{reverse_etl_table_uri}``).
    """
    name = os.environ.get(CATALOG_VARIABLE) or DEFAULT_CATALOG
    return DEFAULT_CATALOG if name.lower() in RESERVED_CATALOGS else name


def _is_taken(error: Exception, path: Path) -> bool:
    """Whether another process has the file ``path`` open, by what DuckDB says."""
    # Windows says why in the language of the system, after these words of DuckDB.
    taken = "Cannot open file" if WINDOWS else "Could not set lock on file"
    return taken in str(error) and path.exists()


def _attach(connection, path: Path, read_only: bool) -> None:
    """Attach the file, when no other process is writing to it.

    DuckDB lets one process at a time open a file to write, and each task opens it for
    as long as it needs, so the tasks of two runs take turns.
    """
    import duckdb

    statement = (
        f"ATTACH {literal(str(path))} AS {quote(attached_catalog())}"
        f"{' (READ_ONLY)' if read_only else ''}"
    )
    limit = READ_WAIT if read_only else WRITE_WAIT
    end = time.monotonic() + limit
    told = False
    while True:
        try:
            connection.execute(statement)
            return
        except duckdb.IOException as error:
            if not _is_taken(error, path):
                raise
            if time.monotonic() >= end:
                raise TimeoutError(
                    f"Another program has {path} open, and did not close it in "
                    f"{limit:.0f} seconds. Close it and try again. DuckDB says: {error}"
                ) from error
        if not told:
            log.info("Waiting for another program to close %s", path)
            told = True
        time.sleep(_TRY_AGAIN)


@contextmanager
def connect(read_only: bool = False) -> Generator[Any, None, None]:
    """A connection to the warehouse file, in UTC.

    A ``read_only`` one needs the file, and does not create it. When another process has
    the file open, it waits.
    """
    try:
        import duckdb
    except ImportError:
        raise ImportError(
            'The DuckDB warehouse needs duckdb: pip install "debussy[nocloud]"'
        ) from None
    path = warehouse_path() or default_warehouse_path()
    if not read_only:
        path.parent.mkdir(parents=True, exist_ok=True)
    # Attached under the environment's catalog, so table names are qualified
    # with it: a schema called "temp" would otherwise clash with DuckDB's temp
    # catalog, and three-part names built by the pipeline resolve.
    connection = duckdb.connect(":memory:")
    try:
        _attach(connection, path, read_only)
        connection.execute(f"USE {quote(attached_catalog())}")
        connection.execute("SET TimeZone = 'UTC'")
        if not read_only:
            connection.execute(
                f"CREATE TABLE IF NOT EXISTS {METADATA_TABLE} "
                "(dataset VARCHAR, name VARCHAR, partition_type VARCHAR, "
                "partition_field VARCHAR, PRIMARY KEY (dataset, name))"
            )
        yield connection
    finally:
        connection.close()


def without_none(value: Any) -> Any:
    """``value`` without the ``None`` values of its dicts, at any depth."""
    if isinstance(value, dict):
        return {k: without_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [without_none(v) for v in value]
    return value


def local_path(uri: str) -> str:
    path = local_uri(uri)
    if "://" in path:
        raise ValueError(
            f"{uri} is not local: set {STORAGE_ROOT_VARIABLE} (debussy run "
            "--storage-root) to read cloud storage URIs from a directory"
        )
    return system_path(path)


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def table_name(dataset_id: str, table_id: str) -> str:
    return f"{quote(attached_catalog())}.{quote(dataset_id)}.{quote(table_id)}"


def split(table: str) -> tuple[str, str]:
    """The schema and table of ``<catalog>.<schema>.<table>``.

    It also takes ``<schema>.<table>``.
    """
    parts = table.split(".")
    if len(parts) == 2:
        return parts[0], parts[1]
    _, schema, table_id = actions.split_table(table)
    return schema, table_id
