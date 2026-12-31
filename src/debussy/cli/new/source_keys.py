"""The keys that the source of an ingestion declares for its tables."""

from pathlib import Path

from debussy.cli.errors import CliError
from debussy.cli.new.pipeline import Request, identifier
from debussy.connections import resolve_connection
from debussy.core.config.loading import read_yaml_pipeline
from debussy.engine.source import TableKeys, open_source
from debussy.routing.query import Query, table_parts


def source_keys(
    request: Request, path: Path
) -> tuple[dict[str, str | None], dict[str, TableKeys]]:
    """Each movement -> the table that it reads, and the keys that this one declares."""
    config, movements = read_yaml_pipeline(path, request.environment_file)
    sources = {
        identifier(movement["name"]): Query(
            movement.get("extraction_query") or ""
        ).table
        for movement in movements
    }
    source_type = config.get("source_type")
    connection = config.get("source_connection") or config.get("secret_manager_uri")
    if not (source_type and connection):
        return sources, {}
    platform = request.environment.platform
    try:
        settings = resolve_connection(
            connection, storage_conn_id=platform.connection_id if platform else None
        )
        with open_source(
            source_type, settings, config.get("source_name") or ""
        ) as source:
            declared = {}
            for name, table in sources.items():
                if table:
                    schema, table_name = split_name(table)
                    declared[name] = source.keys(table_name, schema)
            return sources, declared
    except (CliError, ValueError) as error:
        print(
            f"The keys of {path.parent.name} are not the ones that its source declares, "
            f"since it cannot be read: {error}",
            file=request.out,
        )
        return sources, {}


def split_name(table: str) -> tuple[str | None, str]:
    """The schema, if any, and the name of a table, as a query has it."""
    parts = table_parts(table)
    return (parts[-2] if len(parts) > 1 else None, parts[-1])
