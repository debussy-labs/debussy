"""The table definitions of an RDBMS ingestion, from the source.

``read_movements`` describes the result of each movement's extraction query (``source``)
and gives its columns ISO types (``definition``). ``generate`` writes the definitions and
``compare`` compares them with the source, also with the columns of the source's table
that the query (``query``) does not name.
"""

import datetime as dt
from collections.abc import Iterator
from dataclasses import asdict, dataclass, field
from pathlib import Path

import jinja2

from debussy.application.environment import pipeline_environment_file
from debussy.application.errors import ApplicationError, DefinitionNotFound
from debussy.application.schema import definition
from debussy.connections import resolve_connection
from debussy.core.config.loading import composition_type_of, read_yaml_pipeline
from debussy.core.config.pipeline import ConfigPipeline
from debussy.core.contracts.table import Table
from debussy.core.contracts.tasks.context import RunContext
from debussy.core.contracts.types import NativeColumn
from debussy.engine.source import Source, SourceError, open_source

#: The only pipeline type whose table definitions come from a source that is read here.
PIPELINE_TYPE = "rdbms_ingestion"
DEFINITION_KEY = "raw_table_definition"
DEFINITIONS_FOLDER = "table_schemas"


@dataclass(frozen=True)
class Movement:
    """What the source has for a movement."""

    name: str
    #: ``raw_table_definition``: a path, the definition itself, or ``None``.
    definition: str | dict | None
    columns: list[definition.SourceColumn]
    partition_keys: list[str]
    granularity: str
    #: The columns of the source's table that the query does not name.
    not_read: list[definition.SourceColumn] = field(default_factory=list)
    #: Why ``not_read`` is not known, or ``None``.
    not_compared: str | None = None
    description: str | None = None

    def render(self) -> str:
        return definition.render(
            self.columns, self.partition_keys, self.granularity, self.description
        )


def first_interval(pipeline: ConfigPipeline) -> RunContext:
    """A run of the pipeline's first day, which gives the queries their dates."""
    start = pipeline.start_date or dt.datetime.now(dt.UTC)
    return RunContext(
        logical_date=start,
        data_interval_end=start + dt.timedelta(days=1),
        dag_id=pipeline.id or "",
    )


def read_movements(
    path: Path, env: str | None, only: str | None = None, new_columns: bool = False
) -> list[Movement]:
    """The movements of the pipeline ``path``, with their columns in the source.

    With ``new_columns``, also the columns of its tables that the queries do not read.
    """
    environment_file = pipeline_environment_file(path, env)
    kind = composition_type_of(path)
    if kind is not None and kind != PIPELINE_TYPE:
        raise ApplicationError(
            f"{path} is of type {kind}: {PIPELINE_TYPE} is the only one whose table "
            "definitions come from a source database"
        )
    config, movements = read_yaml_pipeline(path, environment_file)
    names = [movement["name"] for movement in movements]
    if only is not None:
        movements = [m for m in movements if m["name"] == only]
        if not movements:
            raise ApplicationError(
                f"No movement {only!r}: the movements are {', '.join(names)}"
            )
    platform = config["environment"].platform
    warehouse = config["environment"].warehouse
    connection = config.get("source_connection") or config.get("secret_manager_uri")
    source_type = config.get("source_type")
    if not (connection and source_type):
        raise ApplicationError(
            f"{path}: source.type and source.connection are required"
        )
    settings = resolve_connection(
        connection, storage_conn_id=platform.connection_id if platform else None
    )
    # It is also the database, for a connection that names none.
    source_name = config.get("source_name") or ""
    context = first_interval(config["pipeline"])
    with open_source(source_type, settings, source_name) as source:
        return [
            _read_movement(
                movement, source, context, warehouse and warehouse.type, new_columns
            )
            for movement in movements
        ]


def _read_movement(
    movement: dict,
    source: Source,
    context: RunContext,
    warehouse: str | None,
    new_columns: bool,
) -> Movement:
    name = movement["name"]
    partitioning = movement.get("data_partitioning") or {}
    try:
        query = context.render(movement["extraction_query"])
        partition = context.render(partitioning.get("destination_partition") or "")
    except jinja2.TemplateError as error:
        raise ApplicationError(
            f"{name}: cannot render the extraction query: {error}"
        ) from None
    native = source.describe(query, f"{name}: cannot describe the extraction query")
    not_read, not_compared = [], None
    if new_columns:
        try:
            missed = _not_read(
                source, query, {column.name.lower() for column in native}
            )
            not_read = definition.source_columns(
                missed, source.entry.iso_type, warehouse
            )
        except (ApplicationError, SourceError) as error:
            not_compared = str(error)
    table = None if new_columns else source.query_info(query).single_table
    return Movement(
        name=name,
        description=source.table_comment(table) if table else None,
        definition=movement.get(DEFINITION_KEY),
        columns=definition.source_columns(native, source.entry.iso_type, warehouse),
        partition_keys=definition.partition_columns(
            partitioning.get("storage_partition_schema")
        ),
        granularity=definition.granularity(partition),
        not_read=not_read,
        not_compared=not_compared,
    )


def _not_read(source: Source, sql: str, returned: set[str]) -> list[NativeColumn]:
    """The columns of the table of the query ``sql`` that it does not name.

    ``returned`` has the names of its result, which a ``*`` does not say.
    """
    query = source.query_info(sql)
    if query.table is None:
        raise ApplicationError("the query is not a plain SELECT from one table")
    known = returned | query.names() | query.left_out
    columns = source.describe_table(query.table)
    return [column for column in columns if column.name.lower() not in known]


@dataclass(frozen=True)
class Generated:
    """What ``generate`` did for a movement."""

    movement: Movement
    #: ``None`` for a table definition that is in the pipeline, not in a file.
    file: Path | None
    #: Whether the file was written, or kept as it was.
    written: bool

    @property
    def to_add(self) -> str | None:
        """The line that the movement needs to use the file, or ``None``."""
        if self.file is None or self.movement.definition is not None:
            return None
        return (
            f"{DEFINITION_KEY}: "
            f"${{DEBUSSY__PIPELINE_FOLDER}}/{DEFINITIONS_FOLDER}/{self.file.name}"
        )


def generate(
    path: Path, movements: list[Movement], overwrite: bool = False
) -> Iterator[Generated]:
    """Write the table definition of each movement of the pipeline ``path``.

    A file that exists is kept, unless ``overwrite``.
    """
    for movement in movements:
        if isinstance(movement.definition, dict):
            yield Generated(movement, None, written=False)
            continue
        file = Path(
            movement.definition
            or path.parent / DEFINITIONS_FOLDER / f"{movement.name}.yaml"
        )
        write = overwrite or not file.exists()
        if write:
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text(movement.render(), encoding="utf-8")
        yield Generated(movement, file, written=write)


def _load_definition(movement: Movement) -> Table:
    if movement.definition is None:
        raise ApplicationError(f"{movement.name} has no {DEFINITION_KEY} to compare")
    if isinstance(movement.definition, dict):
        return Table.load_from_dict(movement.definition, movement.name)
    if not Path(movement.definition).is_file():
        raise DefinitionNotFound(
            f"{movement.name}: no such file: {movement.definition}"
        )
    return Table.load_from_file(movement.definition)


@dataclass(frozen=True)
class Comparison:
    """The table definition of a movement, compared with the source."""

    movement: Movement
    differences: list[definition.Difference]
    #: Whether a column of the source's table that the query does not name also differs.
    strict: bool

    @property
    def ok(self) -> bool:
        return not (self.differences or (self.strict and self.movement.not_read))

    def to_dict(self) -> dict:
        return {
            "name": self.movement.name,
            "ok": self.ok,
            "differences": [asdict(difference) for difference in self.differences],
            "new_columns": [
                {"column": column.name, "source": column.type}
                for column in self.movement.not_read
            ],
            "new_columns_error": self.movement.not_compared,
        }


@dataclass(frozen=True)
class SchemaCheck:
    """The table definitions of a pipeline, compared with the source."""

    movements: list[Comparison]

    @property
    def ok(self) -> bool:
        return all(comparison.ok for comparison in self.movements)

    def to_dict(self) -> dict:
        return {
            "ok": self.ok,
            "movements": [comparison.to_dict() for comparison in self.movements],
        }


def compare(movements: list[Movement], strict: bool = False) -> SchemaCheck:
    """Compare the table definition of each movement with the source.

    With ``strict``, a column of the source's table that the query does not read also
    makes a movement not ``ok``.
    """
    tables = [_load_definition(movement) for movement in movements]
    return SchemaCheck(
        [
            Comparison(
                movement,
                definition.differences(
                    table, movement.columns, movement.partition_keys
                ),
                strict,
            )
            for movement, table in zip(movements, tables, strict=True)
        ]
    )
