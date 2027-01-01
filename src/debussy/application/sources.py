"""The source database of a pipeline, and the keys that it declares."""

from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from debussy.application.errors import ApplicationError
from debussy.connections import resolve_connection
from debussy.core.config.loading import read_yaml_pipeline
from debussy.engine.source import Source, TableKeys, open_source
from debussy.routing.query import Query, split_name


def _source_of(config: dict) -> tuple[str, str] | None:
    """The type and the connection of the source, for a pipeline that has both."""
    source_type = config.get("source_type")
    connection = config.get("source_connection") or config.get("secret_manager_uri")
    return (source_type, connection) if source_type and connection else None


@contextmanager
def pipeline_source(path: Path, config: dict) -> Generator[Source]:
    """The source of the pipeline ``path``, open, from its ``config``."""
    source = _source_of(config)
    if source is None:
        raise ApplicationError(
            f"{path}: source.type and source.connection are required"
        )
    source_type, connection = source
    platform = config["environment"].platform
    settings = resolve_connection(
        connection, storage_conn_id=platform.connection_id if platform else None
    )
    # The name is also the database, for a connection that names none.
    with open_source(source_type, settings, config.get("source_name") or "") as opened:
        yield opened


@dataclass(frozen=True)
class DeclaredKeys:
    """What the source of an ingestion says about the tables that it reads."""

    #: Each movement -> the table that its query reads, or ``None``.
    tables: dict[str, str | None]
    #: Each movement -> the keys of that table.
    keys: dict[str, TableKeys]
    #: Why the source could not be read, or ``None``.
    error: str | None = None


def declared_keys(path: Path, environment_file: Path) -> DeclaredKeys:
    """The keys that the source of the ingestion ``path`` declares for its tables.

    There are none when the pipeline names no source, or when the source cannot be read.
    """
    config, movements = read_yaml_pipeline(path, environment_file)
    tables = {
        movement["name"]: Query(movement.get("extraction_query") or "").table
        for movement in movements
    }
    if _source_of(config) is None:
        return DeclaredKeys(tables, {})
    try:
        with pipeline_source(path, config) as source:
            keys = {}
            for name, table in tables.items():
                if table:
                    schema, table_name = split_name(table)
                    keys[name] = source.keys(table_name, schema)
            return DeclaredKeys(tables, keys)
    except ValueError as error:
        return DeclaredKeys(tables, {}, str(error))
