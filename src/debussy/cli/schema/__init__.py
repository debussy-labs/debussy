"""``debussy schema``: the table definitions of an RDBMS ingestion, from the source.

``generate`` writes them and ``check`` compares them with the source. Both describe the
result of each movement's extraction query (``source``) and give its columns ISO types
(``definition``).
"""

import datetime as dt
import sys
from dataclasses import dataclass
from pathlib import Path

import jinja2

from debussy.cli.environment import pipeline_environment_file
from debussy.cli.errors import EXIT_FAILED, EXIT_OK, CliError
from debussy.cli.schema import definition
from debussy.cli.schema.source import open_source
from debussy.connections import resolve_connection
from debussy.core.config.loading import composition_type_of, read_yaml_pipeline
from debussy.core.config.pipeline import ConfigPipeline
from debussy.core.contracts.table import Table
from debussy.core.contracts.tasks.context import RunContext

#: The only pipeline type whose table definitions come from a source the CLI reads.
PIPELINE_TYPE = "rdbms_ingestion"
DEFINITION_KEY = "raw_table_definition"
DEFINITIONS_FOLDER = "table_schemas"


def add_parser(commands) -> None:
    schema = commands.add_parser(
        "schema",
        help="write an ingestion's table definitions from the source, or compare them",
    )
    actions = schema.add_subparsers(
        dest="schema_command", required=True, metavar="ACTION"
    )
    for name, text in (
        ("generate", "write the table definition of each movement from the source"),
        (
            "check",
            "compare the table definitions with the source: 0 when they match, "
            "1 when they differ, 2 when one cannot be read",
        ),
    ):
        action = actions.add_parser(name, help=text, description=text)
        action.add_argument("pipeline", help=f"a pipeline YAML file ({PIPELINE_TYPE})")
        action.add_argument(
            "--env",
            metavar="FILE",
            help="environment YAML (default: as debussy validate)",
        )
        action.add_argument("--movement", metavar="NAME", help="only this movement")
        if name == "generate":
            action.add_argument(
                "--force", action="store_true", help="overwrite the files that exist"
            )


@dataclass(frozen=True)
class Movement:
    """What the source has for a movement."""

    name: str
    #: ``raw_table_definition``: a path, the definition itself, or ``None``.
    definition: str | dict | None
    columns: list[definition.SourceColumn]
    partition_keys: list[str]
    granularity: str

    def render(self) -> str:
        return definition.render(self.columns, self.partition_keys, self.granularity)


def warn_of_choices(name: str, columns: list[definition.SourceColumn]) -> None:
    """Print a warning for each column of ``name`` whose type needs a choice."""
    for column in columns:
        if column.reason:
            print(
                f"debussy: warning: {name}.{column.name} is written as {column.type} "
                f"with a TODO: {column.reason}",
                file=sys.stderr,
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
    path: Path, env: str | None, only: str | None = None
) -> list[Movement]:
    """The movements of the pipeline ``path``, with their columns in the source."""
    environment_file = pipeline_environment_file(path, env)
    kind = composition_type_of(path)
    if kind is not None and kind != PIPELINE_TYPE:
        raise CliError(
            f"{path} is of type {kind}: debussy schema is for {PIPELINE_TYPE}, the only "
            "one whose table definitions come from a source database"
        )
    config, movements = read_yaml_pipeline(path, environment_file)
    names = [movement["name"] for movement in movements]
    if only is not None:
        movements = [m for m in movements if m["name"] == only]
        if not movements:
            raise CliError(
                f"No movement {only!r}: the movements are {', '.join(names)}"
            )
    platform = config["environment"].platform
    warehouse = config["environment"].warehouse
    connection = config.get("source_connection") or config.get("secret_manager_uri")
    source_type = config.get("source_type")
    if not (connection and source_type):
        raise CliError(f"{path}: source.type and source.connection are required")
    settings = resolve_connection(
        connection, storage_conn_id=platform.connection_id if platform else None
    )
    # It is also the database, for a connection that names none.
    source_name = config.get("source_name") or ""
    context = first_interval(config["pipeline"])
    with open_source(source_type, settings, source_name) as source:
        return [
            _read_movement(movement, source, context, warehouse and warehouse.type)
            for movement in movements
        ]


def _read_movement(movement: dict, source, context: RunContext, warehouse):
    name = movement["name"]
    partitioning = movement.get("data_partitioning") or {}
    try:
        query = context.render(movement["extraction_query"])
        partition = context.render(partitioning.get("destination_partition") or "")
    except jinja2.TemplateError as error:
        raise CliError(f"{name}: cannot render the extraction query: {error}") from None
    native = source.describe(query, f"{name}: cannot describe the extraction query")
    return Movement(
        name=name,
        definition=movement.get(DEFINITION_KEY),
        columns=definition.source_columns(native, source.entry.iso_type, warehouse),
        partition_keys=definition.partition_columns(
            partitioning.get("storage_partition_schema")
        ),
        granularity=definition.granularity(partition),
    )


def _generate(path: Path, movements: list[Movement], force: bool, out) -> int:
    for movement in movements:
        if isinstance(movement.definition, dict):
            print(
                f"kept     {movement.name}: its table definition is in the pipeline, "
                "not in a file",
                file=out,
            )
            continue
        file = Path(
            movement.definition
            or path.parent / DEFINITIONS_FOLDER / f"{movement.name}.yaml"
        )
        if file.exists() and not force:
            print(f"kept     {file} (--force overwrites it)", file=out)
        else:
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text(movement.render(), encoding="utf-8")
            warn_of_choices(movement.name, movement.columns)
            print(f"wrote    {file}", file=out)
        if movement.definition is None:
            print(
                f"         add to the movement {movement.name}: {DEFINITION_KEY}: "
                f"${{DEBUSSY__PIPELINE_FOLDER}}/{DEFINITIONS_FOLDER}/{file.name}",
                file=out,
            )
    return EXIT_OK


def _load_definition(movement: Movement) -> Table:
    if movement.definition is None:
        raise CliError(f"{movement.name} has no {DEFINITION_KEY} to compare")
    if isinstance(movement.definition, dict):
        return Table.load_from_dict(movement.definition, movement.name)
    if not Path(movement.definition).is_file():
        raise CliError(
            f"{movement.name}: no such file: {movement.definition} "
            "(debussy schema generate writes it)"
        )
    return Table.load_from_file(movement.definition)


def _check(movements: list[Movement], out) -> int:
    code = EXIT_OK
    tables = [_load_definition(movement) for movement in movements]
    for movement, table in zip(movements, tables, strict=True):
        found = definition.differences(table, movement.columns, movement.partition_keys)
        print(f"{movement.name}: {'differs' if found else 'ok'}", file=out)
        for line in found:
            print(f"  {line}", file=out)
        code = EXIT_FAILED if found else code
    return code


def cmd_schema(args, out) -> int:
    path = Path(args.pipeline)
    movements = read_movements(path, args.env, args.movement)
    if args.schema_command == "check":
        return _check(movements, out)
    return _generate(path, movements, args.force, out)
