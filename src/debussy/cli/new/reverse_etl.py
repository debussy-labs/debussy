"""A new reverse ETL, to a database or to a storage, from a template.

Each movement keeps its query's rows in the reverse ETL layer with the run's date, reads
that date's last rows back and sends them, so a run sends one version of its date's rows.
"""

from dataclasses import dataclass
from pathlib import Path

from debussy.cli.errors import CliError
from debussy.cli.new.pipeline import (
    PIPELINE_FILE,
    Request,
    connection_help,
    identifier,
    yaml_block,
    yaml_quoted,
)
from debussy.cli.new.synthetic import OPTIONS as SYNTHETIC_OPTIONS
from debussy.cli.schema.definition import yaml_scalar
from debussy.pipeline.reverse_etl.motif.storage_to_storage import FILE_DESTINATIONS
from debussy.registry.providers import declared
from debussy.routing import rdbms, storage

TO_DATABASE = "reverse_etl_warehouse_to_rdbms"
_LOCAL = "local"
_FORMATS = ("CSV", "PARQUET")
_QUERY_OPTIONS = ("query", "query_file", "table")
_CONNECTION_EXAMPLE = (
    '{{"type": "{type}", "host": "...", "user": "...", "password": "..."}}'
)
_KEY_NOTE = (
    "# Create the table with a primary key: without one, running a date again adds its",
    "# rows again.",
)
#: A query's own indentation, inside the one that adds the run's date.
_INDENT = "  "


@dataclass(frozen=True)
class Movement:
    name: str
    query: str
    destination_type: str
    destination: str
    connection: str
    format: str = "PARQUET"
    delimiter: str = ","

    @property
    def file_name(self) -> str:
        return f"{self.name}_{{{{ ds_nodash }}}}.{self.format.lower()}"


def write(request: Request) -> dict[str, str]:
    """The files of the pipeline."""
    sql = declared("WAREHOUSE_SQL").get(request.warehouse)
    if sql is None:
        raise CliError(
            f"The environment's warehouse is {request.warehouse}: a reverse ETL is "
            f"written for {', '.join(sorted(declared('WAREHOUSE_SQL')))}"
        )
    defaults = request.args.movement_defaults or {}
    for options in (defaults, *(request.args.movements or [])):
        for option in SYNTHETIC_OPTIONS:
            if option in options:
                shown = option.replace("_", "-")
                raise CliError(f"--{shown} is for synthetic_to_rdbms")
    given = request.args.movements or _asked(request)
    movements = [_movement(request, {**defaults, **options}) for options in given]
    names = [movement.name.lower() for movement in movements]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise CliError(f"More than one movement is named {', '.join(repeated)}")
    for movement in {movement.connection: movement for movement in movements}.values():
        _explain_connection(movement, request)
    print(
        "Review the queries: they are a template. The destination gets every column of "
        "extraction_query_from_temp.",
        file=request.out,
    )
    return {PIPELINE_FILE: _composition(request, movements, sql)}


def _explain_connection(movement: Movement, request: Request) -> None:
    if movement.destination_type == _LOCAL:
        return
    example = _CONNECTION_EXAMPLE.format(type=movement.destination_type)
    if help_ := connection_help(movement.connection, example):
        print(
            f"The connection {movement.connection} is not set. Before a local run:\n"
            f"  {help_}",
            file=request.out,
        )


def _asked(request: Request) -> list[dict]:
    """The movements, asked one by one until an empty name."""
    if request.questions.no_input:
        raise CliError("Name the movements with --movement NAME")
    names = [request.questions.require("Movement name", "--movement")]
    while name := request.questions.answer("Another movement (Enter: no more)", ""):
        names.append(name)
    return [{"name": name} for name in names]


def _movement(request: Request, options: dict) -> Movement:
    questions = request.questions
    name = identifier(options["name"])
    query = _query(name, options, request)
    to_database = request.type == TO_DATABASE
    kinds = (
        tuple(sorted(rdbms.destinations()))
        if to_database
        else storage.destination_types()
    )
    kind = options.get("destination_type") or questions.require(
        f"{name}: destination type ({'/'.join(kinds)})", "--destination-type"
    )
    if kind.lower() not in kinds:
        raise CliError(f"{name}: {kind!r} is not one of {', '.join(kinds)}")
    kind = kind.lower()
    destination = options.get("destination") or questions.require(
        f"{name}: destination ({_destination_form(kind, to_database)})",
        "--destination",
    )
    connection = options.get("connection")
    if not connection:
        connection = (
            _LOCAL
            if kind == _LOCAL
            else questions.require(f"{name}: destination connection id", "--connection")
        )
    if to_database:
        for option in ("format", "delimiter"):
            if option in options:
                raise CliError(f"--{option} is for a reverse ETL to a storage")
        kind = rdbms.destinations()[kind]
        return Movement(name, query, kind, destination, connection)
    file_format = options.get("format") or questions.answer(
        f"{name}: file format", _FORMATS[0], _FORMATS
    )
    if file_format.upper() not in _FORMATS:
        raise CliError(f"{name}: {file_format!r} is not one of {', '.join(_FORMATS)}")
    file_format = file_format.upper()
    delimiter = options.get("delimiter", ",")
    if file_format == "CSV" and "delimiter" not in options:
        delimiter = questions.answer(f"{name}: field delimiter", ",")
    movement = Movement(
        name, query, kind, destination, connection, file_format, delimiter
    )
    if kind in FILE_DESTINATIONS and "." not in Path(destination).name:
        # The destination is the file's, not a folder's.
        uri = f"{destination.rstrip('/')}/{movement.file_name}"
        return Movement(name, query, kind, uri, connection, file_format, delimiter)
    return movement


def _destination_form(kind: str, to_database: bool) -> str:
    if to_database:
        return "<schema>.<table>"
    return "the file's URI or path" if kind in FILE_DESTINATIONS else "the folder's URI"


def _query(name: str, options: dict, request: Request) -> str:
    given = [option for option in _QUERY_OPTIONS if options.get(option)]
    if len(given) > 1:
        shown = ", ".join(f"--{option.replace('_', '-')}" for option in given)
        raise CliError(f"{name}: give only one of {shown}")
    if options.get("query_file"):
        text = Path(options["query_file"]).expanduser().read_text(encoding="utf-8")
    elif options.get("table"):
        text = _whole_table(options["table"])
    else:
        text = options.get("query") or request.questions.require(
            f"{name}: warehouse query, or the table to send",
            "--query, --query-file or --table",
        )
        if len(text.split()) == 1:
            text = _whole_table(text)
    text = text.strip().rstrip(";").rstrip()
    if not text:
        raise CliError(f"{name}: the query is empty")
    return text


def _whole_table(table: str) -> str:
    # The table and the query are the user's own.
    return f"SELECT * FROM {table}"  # noqa: S608


def _composition(request: Request, movements: list[Movement], sql: dict) -> str:
    destinations = dict.fromkeys(movement.destination_type for movement in movements)
    lines = [
        "# A reverse ETL written by `debussy new pipeline` from a template.",
        "# Review the queries: the destination gets every column of",
        "# extraction_query_from_temp, and an existing destination table must have them.",
        *(_KEY_NOTE if request.type == TO_DATABASE else ()),
        f"composition_type: {request.type}",
        f"name: {request.name}",
        *request.header(
            (*(f"destiny:{kind}" for kind in destinations), "type:reverse_etl"),
            f"Reverse ETL to {', '.join(destinations)}",
        ),
        "movements:",
    ]
    for movement in movements:
        lines += _movement_lines(request, movement, sql)
    return "\n".join(lines) + "\n"


def _movement_lines(request: Request, movement: Movement, sql: dict) -> list[str]:
    table = sql.get(
        "reverse_etl_table",
        f"${{DEBUSSY__REVERSE_ETL_DATASET}}.{request.name}_{movement.name}",
    )
    # The pipeline formats this query before the run does, which halves the braces.
    run_date = sql["timestamp"].format(value="{{{{ logical_date }}}}")
    from_temp = (
        f"SELECT *\nFROM {table}\n"  # noqa: S608
        f"WHERE execution_date = {run_date}\n"
        "  AND load_ts = (\n"
        f"    SELECT MAX(load_ts) FROM {table}\n"
        f"    WHERE execution_date = {run_date}\n"
        "  )"
    )
    lines = [
        f"  - name: {yaml_scalar(movement.name)}",
        *yaml_block("reverse_etl_query", _with_run_date(movement.query, sql), 4),
        "    reverse_etl_dataset_partition_type: DAY",
        "    reverse_etl_dataset_partition_field: execution_date",
        *yaml_block("extraction_query_from_temp", from_temp, 4),
        "    output_config:",
        f"      format: {movement.format}",
        f"      file_name: {yaml_quoted(movement.file_name)}",
    ]
    if movement.format == "CSV":
        lines.append(f"      field_delimiter: {_delimiter(movement.delimiter)}")
    return [
        *lines,
        f"    destination_type: {movement.destination_type}",
        f"    destination_uri: {yaml_quoted(movement.destination)}",
        f"    destination_connection_id: {yaml_scalar(movement.connection)}",
    ]


def _delimiter(text: str) -> str:
    return '"\\t"' if text in ("\t", "\\t") else yaml_quoted(text)


def _with_run_date(query: str, sql: dict) -> str:
    run_date = sql["timestamp"].format(value="{{ logical_date }}")
    # A line comment at the end of the query must not hide the parenthesis.
    indented = "\n".join(f"{_INDENT}{line}" for line in query.splitlines())
    return (
        f"SELECT\n  q.*,\n  {run_date} AS execution_date,\n  {sql['now']} AS load_ts\n"
        f"FROM (\n{indented}\n) AS q"
    )
