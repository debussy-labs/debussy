"""A new ``rdbms_ingestion``, from the tables of the source database.

What it shares with a ``bigquery_ingestion`` has public names.
"""

import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from debussy.application.errors import ApplicationError, RequestError
from debussy.application.new.dialog import ConnectionNotSet, unset_connection
from debussy.application.new.pipeline import (
    PIPELINE_FILE,
    Request,
    identifier,
    yaml_block,
)
from debussy.application.schema import DEFINITIONS_FOLDER, definition
from debussy.application.schema.definition import (
    SourceColumn,
    type_choices,
    yaml_scalar,
)
from debussy.connections import resolve_connection
from debussy.core.contracts import types
from debussy.engine.source import Source, open_source
from debussy.registry.providers import declared
from debussy.routing import rdbms

#: The columns that say when a row changed, the best first.
CHANGE_COLUMNS = (
    "updated_at",
    "last_update",
    "modified_at",
    "last_modified",
    "created_at",
)
FULL = "full"
FOLDER_TIME = "%Y-%m-%d %H:%M:%S"
_CONNECTION_EXAMPLE = (
    '{"type": "mysql", "host": "...", "user": "...", "password": "...", '
    '"database": "..."}'
)


@dataclass(frozen=True)
class TableToIngest:
    """A table of the source, and how to ingest it."""

    movement: str
    #: Its name in a query, and its columns' names.
    from_: str
    names: list[str]
    columns: list[SourceColumn]
    #: The column of the incremental load, or ``None`` for a full one.
    changed: str | None
    #: The same one, as a name in a query.
    changed_name: str | None
    description: str | None
    #: The user's own query, which replaces the one of ``from_``.
    query: str | None = None


@dataclass(frozen=True)
class Ingestion:
    """What the pipeline file is written from."""

    source_type: str
    database: str
    #: ``None`` when the movements read through ``extract_connection``.
    connection: str | None
    #: The connection that writes the raw vault.
    extract_connection: str
    tables: list[TableToIngest]
    #: How the source's SQL writes a time, with ``{value}`` in place of its text.
    timestamp: str
    granularity: str


def write(request: Request) -> dict[str, str]:
    """The files of the pipeline."""
    dialog = request.dialog
    connection = request.given.source or dialog.require(
        "Source connection (an id, or a secret URI)", "source"
    )
    if unset := unset_connection(connection, _CONNECTION_EXAMPLE):
        raise ConnectionNotSet(unset)
    platform = request.environment.platform
    settings = resolve_connection(
        connection, storage_conn_id=platform.connection_id if platform else None
    )
    source_type = _source_type(settings, request)
    database = _database(source_type, settings, request)
    with open_source(source_type, settings, database) as source:
        names = _tables(source, request)
        tables = [_read_table(source, name, request) for name in names]
        timestamp = getattr(source.entry, "TIMESTAMP_LITERAL", "'{value}'")
    repeated = _repeated(tables)
    if repeated:
        raise ApplicationError(
            f"More than one table is named {', '.join(repeated)}: ingest one of them in "
            "another pipeline"
        )
    return files(
        request,
        Ingestion(
            source_type,
            database,
            connection,
            storage_connection(request),
            tables,
            timestamp,
            partition_granularity(request.schedule, dialog.warn),
        ),
    )


def storage_connection(request: Request) -> str:
    """The connection of the environment's storage."""
    platform = request.environment.platform
    return (platform.connection_id if platform else None) or "local"


def files(request: Request, ingestion: Ingestion) -> dict[str, str]:
    """The pipeline file, and a table definition for each table."""
    dialog, granularity = request.dialog, ingestion.granularity
    files = {PIPELINE_FILE: _composition(request, ingestion)}
    keys = list(definition.PARTITION_COLUMNS)
    for table in ingestion.tables:
        for choice in type_choices(table.movement, table.columns):
            dialog.warn(choice)
        files[f"{DEFINITIONS_FOLDER}/{table.movement}.yaml"] = definition.render(
            table.columns, keys, granularity, table.description
        )
    return files


def _repeated(tables: list[TableToIngest]) -> list[str]:
    names = [table.movement.lower() for table in tables]
    return sorted({name for name in names if names.count(name) > 1})


def _source_type(settings: dict, request: Request) -> str:
    """The database's own name, from the connection or a question."""
    given = settings.get("type")
    if not given and settings.get("url"):
        given = re.split(r"[:+]", settings["url"], maxsplit=1)[0]
    databases = rdbms.names()
    if not given:
        if request.dialog.no_input:
            raise ApplicationError(
                'The source connection has no "type": add it, one of '
                f"{', '.join(sorted(rdbms.registered()))}"
            )
        return request.dialog.choose(
            "Source database", "", tuple(sorted(rdbms.registered()))
        )
    if given.lower() not in databases:
        raise ApplicationError(
            f"No database {given!r}: the source connection's type is one of "
            f"{', '.join(sorted(databases))}"
        )
    return databases[given.lower()]


def _database(source_type: str, settings: dict, request: Request) -> str:
    """The name of the source, which is its database's when the connection has none."""
    database = settings.get("database")
    path = settings.get("path")
    if not (database or path) and settings.get("url"):
        from sqlalchemy.engine import make_url

        database = make_url(settings["url"]).database
    if getattr(rdbms.find(source_type), "IS_FILE", False):
        database = Path(path or database or request.name).stem
    if database:
        return database
    text = "Source database's name"
    if answer := request.dialog.answer(text, ""):
        return answer
    raise ApplicationError(f'{text}: give it with "database" in the connection')


def _tables(source: Source, request: Request) -> list[str]:
    """The tables to ingest: the ones given, else chosen among the source's."""
    if request.given.tables:
        return list(request.given.tables)
    found = source.tables(request.given.schema)
    if not found:
        raise RequestError(
            "The source has no table there: name a schema with {schema}", "schema"
        )
    return request.dialog.several("Tables to ingest", found)


def _read_table(source: Source, name: str, request: Request) -> TableToIngest:
    schema, _, table = name.rpartition(".")
    schema = schema or request.given.schema or ""
    parts = [*(part for part in schema.split(".") if part), table]
    from_ = ".".join(source.quote(part) for part in parts)
    # The query is a constant around quoted identifiers.
    native = source.describe(f"SELECT * FROM {from_}", f"Cannot read the table {name}")  # noqa: S608
    columns = definition.source_columns(
        native, source.entry.iso_type, request.warehouse
    )
    changed = changed_column(name, columns, request)
    return TableToIngest(
        movement=identifier(table),
        from_=from_,
        names=[source.quote(column.name) for column in columns],
        columns=columns,
        changed=changed,
        changed_name=source.quote(changed) if changed else None,
        description=source.table_comment(from_),
    )


def changed_column(
    name: str, columns: list[SourceColumn], request: Request
) -> str | None:
    """The column of the incremental load, or ``None`` for a full one."""
    times = {
        column.name.lower(): column.name
        for column in columns
        if column.is_known and _is_timestamp(column.type)
    }
    if not times:
        return None
    best = next((c for c in CHANGE_COLUMNS if c in times), next(iter(times)))
    answer = request.dialog.choose(
        f"{name}: the column that says when a row changed, for an incremental load, "
        f"or {FULL}",
        times[best],
        (*times.values(), FULL),
    )
    return None if answer == FULL else answer


def _is_timestamp(iso: str) -> bool:
    kind = types.parse(iso)
    return kind.name.startswith("TIMESTAMP") and not kind.array


def partition_granularity(schedule: str | None, warn: Callable[[str], None]) -> str:
    """The partitions of the raw tables: one a run, down to the hour."""
    if schedule is None or schedule.startswith("@"):
        return "HOUR" if schedule == "@hourly" else "DAY"
    minute, hour, *_ = schedule.split()
    if not minute.isdigit():
        warn(
            f"{schedule!r} runs more than once an hour, and the raw "
            "tables have a partition an hour: each run replaces the last one's. Change "
            "destination_partition, or run once an hour"
        )
        return "HOUR"
    return "DAY" if hour.isdigit() else "HOUR"


def _partition_schema(request: Request, load: str, prefix: str) -> list[str]:
    sql = declared("WAREHOUSE_SQL").get(request.warehouse, {})
    folder_time = sql.get("folder_time")
    start, end = f"${{{prefix}_WINDOW_START}}", f"${{{prefix}_WINDOW_END}}"
    if folder_time:
        start = f"data_interval_start.strftime('{folder_time}')"
        end = f"data_interval_end.strftime('{folder_time}')"
    time = f"{folder_time or FOLDER_TIME}%z"
    # A folded text: the lines are joined inside the templates, where a space is nothing.
    return [
        "      storage_partition_schema: >-",
        f"        _load_flag={load}/_ts_window_start={{{{ {start}",
        f"        }}}}/_ts_window_end={{{{ {end}",
        f"        }}}}/_ts_logical={{{{ logical_date.strftime('{time}')",
        f"        }}}}/_ts_ingestion={{{{ run_start.strftime('{time}') }}}}",
    ]


def _query(table: TableToIngest, prefix: str, timestamp: str) -> str:
    if table.query is not None:
        return table.query
    lines = ["SELECT", *(f"  {name}," for name in table.names)]
    lines[-1] = lines[-1].removesuffix(",")
    lines.append(f"FROM {table.from_}")
    if table.changed_name:
        start = timestamp.format(value=f"{{{{ ${{{prefix}_WINDOW_START}} }}}}")
        end = timestamp.format(value=f"{{{{ ${{{prefix}_WINDOW_END}} }}}}")
        lines += [
            f"WHERE {table.changed_name} >= {start}",
            f"  AND {table.changed_name} < {end}",
        ]
    return "\n".join(lines)


def _composition(request: Request, ingestion: Ingestion) -> str:
    source_type, database = ingestion.source_type, ingestion.database
    prefix = request.name.upper()
    partition = "%Y%m%d%H" if ingestion.granularity == "HOUR" else "%Y%m%d"
    lines = [
        "# An ingestion written by `debussy new pipeline` from the source's tables.",
        "# Review it: it is yours to change.",
        f"composition_type: {request.type}",
        f"os_env_prefix: {prefix}",
        f"name: {request.name}",
        "source:",
        f"  type: {source_type}",
        f"  name: {yaml_scalar(database)}",
        *(
            [f"  connection: {yaml_scalar(ingestion.connection)}"]
            if ingestion.connection
            else []
        ),
        *request.header(
            (f"source:{source_type}", "type:ingestion"),
            f"Ingestion of {database} ({source_type})",
        ),
        "  airflow:",
        "    catchup: true",
        "movements:",
    ]
    for table in ingestion.tables:
        load = "incr" if table.changed else "full"
        lines += [
            f"  - name: {yaml_scalar(table.movement)}",
            *yaml_block(
                "extraction_query", _query(table, prefix, ingestion.timestamp), 4
            ),
            f"    extract_connection_id: {yaml_scalar(ingestion.extract_connection)}",
            "    raw_table_definition: ${DEBUSSY__PIPELINE_FOLDER}/"
            f"{DEFINITIONS_FOLDER}/{table.movement}.yaml",
            "    data_partitioning:",
            *_partition_schema(request, load, prefix),
            "      destination_partition: "
            f"\"{{{{ data_interval_start.strftime('{partition}') }}}}\"",
        ]
    return "\n".join(lines) + "\n"
