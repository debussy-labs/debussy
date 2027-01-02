"""A new ``sql_transformation``, from the raw tables of an ingestion or the user's SQL.

A raw table keeps what every load brought. The ``SELECT`` written for it keeps the last
version of each row: the rows of the last load when each one brings the whole table, else
the last row of each key: the primary key that the source declares, or the one the user gives.
"""

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from debussy.application.errors import ApplicationError, RequestError
from debussy.application.new.pipeline import (
    PIPELINE_FILE,
    Request,
    check_options,
    clean_query,
    identifier,
    one_option,
    read_query_file,
)
from debussy.application.new.synthetic import singular
from debussy.application.schema.definition import (
    HASH_KEY,
    PARTITION_COLUMNS,
    partition_columns,
    yaml_scalar,
)
from debussy.application.sources import declared_keys
from debussy.core.config.loading import composition_type_of, load_yaml_pipeline
from debussy.engine.source import TableKeys
from debussy.pipeline.data_ingestion.config.base import ConfigDataIngestionBase
from debussy.pipeline.data_transformation.dependencies import movement_dependencies
from debussy.pipeline.data_transformation.movement_parameters import (
    SqlMovementParameters,
)
from debussy.registry.providers import declared

SQL_FOLDER = "sql"
_OPTIONS = ("query", "query_file", "destination", "key")
_INGESTIONS = ("rdbms_ingestion", "bigquery_ingestion")
_NO_KEY = "none"
#: When a run started: it reads the source as it is then, so its rows are the newest.
_LOADED_AT = "_ts_ingestion"
_WINDOW = "_ts_window_start"
_FULL_LOAD_NOTE = """\
-- Each load brings the whole table, and the raw table keeps them all: read the last one."""
_KEY_NOTE = """\
-- The raw table keeps every version of a row that the loads brought: keep the last one."""
_NO_KEY_NOTE = """\
-- TODO: the raw table keeps every version of a row that the loads brought. To keep the
-- last one, number the versions by the key of the table:
-- https://github.com/debussy-labs/debussy/blob/main/docs/local.md#sql-transformations"""
_FULL_LOAD = re.compile(r"_load_flag=full\b")


@dataclass(frozen=True)
class RawTable:
    """A raw table of the ingestion."""

    #: The movement of the ingestion, and of the new pipeline.
    name: str
    table: str
    columns: tuple[str, ...]
    #: The columns that the loads added.
    added: tuple[str, ...]
    is_full_load: bool
    #: The type of each column, as the table definition has it.
    types: dict[str, str] = field(default_factory=dict)
    #: How the names of the raw tables of the ingestion begin.
    begins: str = ""

    @property
    def needs_key(self) -> bool:
        """Whether its last versions are found by the key of the rows."""
        return _LOADED_AT in self.added and not self.is_full_load


def write(request: Request) -> dict[str, str]:
    """The files of the pipeline."""
    sql = declared("WAREHOUSE_SQL").get(request.warehouse)
    if sql is None:
        raise ApplicationError(
            f"The environment's warehouse is {request.warehouse}: a sql_transformation "
            f"is written for {', '.join(sorted(declared('WAREHOUSE_SQL')))}"
        )
    given = _given(request)
    default_key = (request.given.movement_defaults or {}).get("key")
    source = _ingestion(request, asks=not given)
    tables = raw_tables(request, source) if source else []
    primary = _primary_keys(request, source, tables, given, default_key)
    movements = []
    without_key = []
    for table in tables:
        options = given.pop(table.name, {})
        query = _own_query(table.name, options)
        if query is None:
            declared_key = primary.get(table.name, ())
            key = _key(request, table, options.get("key") or default_key, declared_key)
            if table.needs_key and not key or _LOADED_AT not in table.added:
                without_key.append(table.name)
            query = _last_versions(table, key, sql["quote"])
        movements.append(_movement(table.name, query, options))
    for name, options in (given or _asked(request, movements)).items():
        if options.get("key"):
            raise RequestError(
                f"{name}: {{key}} is for a table of the ingestion of {{from_pipeline}}",
                "key",
                "from_pipeline",
            )
        query = _own_query(name, options) or _answered_query(request, name)
        movements.append(_movement(name, query, options))
    _check(movements, request.environment.catalog)
    if source:
        request.dialog.tell(
            "The two pipelines do not wait for each other: schedule this one for after "
            "the ingestion ends.",
        )
    if without_key:
        request.dialog.tell(
            f"These tables keep every version of a row, and have a TODO in their SQL: "
            f"{', '.join(without_key)}.",
        )
    files = {_sql_file(movement): f"{movement.query}\n" for movement in movements}
    return {PIPELINE_FILE: _composition(request, movements), **files}


def _given(request: Request) -> dict[str, dict]:
    """The options of each movement that the request names."""
    check_options(
        "every movement of a sql_transformation", _defaults(request), ("key",)
    )
    given: dict[str, dict] = {}
    for options in request.given.movements:
        check_options(request.type, options, _OPTIONS)
        name = identifier(options["name"])
        if name in given:
            raise ApplicationError(f"More than one movement is named {name}")
        given[name] = options
    return given


def _defaults(request: Request) -> dict:
    return request.given.movement_defaults


# -- the ingestion --------------------------------------------------------
def ingestions(request: Request) -> dict[str, Path]:
    """The ingestions of the project, by their names."""
    return ingestions_in(request.pipelines)


def ingestions_in(folder: Path) -> dict[str, Path]:
    return {
        path.parent.name if path.name == PIPELINE_FILE else path.stem: path
        for path in sorted(folder.rglob("*"))
        if composition_type_of(path) in _INGESTIONS
    }


def _ingestion(request: Request, asks: bool) -> Path | None:
    """The YAML file of the ingestion to start from, if any."""
    given, *others = request.given.from_pipeline or (None,)
    if others:
        raise RequestError(
            "A sql_transformation takes one {from_pipeline}", "from_pipeline"
        )
    found = ingestions(request)
    if not given and asks and found:
        text = f"Ingestion to start from, of {', '.join(found)} (Enter: none)"
        given = request.dialog.answer(text, "")
    return find_ingestion(given, found) if given else None


def find_ingestion(given: str, found: dict[str, Path]) -> Path:
    """The ingestion ``given``, its name in ``found`` or its YAML file."""
    if given in found:
        return found[given]
    if composition_type_of(given) in _INGESTIONS:
        return Path(given)
    raise ApplicationError(
        f"{given!r} is not an ingestion of the project: "
        f"{', '.join(found) or 'it has none'}"
    )


def raw_tables(request: Request, path: Path) -> list[RawTable]:
    return read_raw_tables(path, request.environment_file)


def read_raw_tables(path: Path, environment_file: Path) -> list[RawTable]:
    """The raw tables that the ingestion ``path`` writes."""
    config, _ = load_yaml_pipeline(path, environment_file)
    if not isinstance(config, ConfigDataIngestionBase):
        raise ApplicationError(f"{path} is not an ingestion")
    tables = []
    for movement in config.movements_parameters:
        definition = movement.raw_table_definition
        if definition is None:
            raise ApplicationError(
                f"{path}: {movement.name} has no raw_table_definition"
            )
        folders = movement.data_partitioning.storage_partition_schema
        loads = {*PARTITION_COLUMNS, *partition_columns(folders), HASH_KEY}
        names = [field.name for field in definition.schema.fields]
        tables.append(
            RawTable(
                name=identifier(movement.name),
                table=f"{config.table_prefix}_{movement.name}",
                columns=tuple(name for name in names if name not in loads),
                added=tuple(name for name in names if name in loads),
                is_full_load=bool(_FULL_LOAD.search(folders)),
                types={field.name: field.type for field in definition.schema.fields},
                begins=config.table_prefix,
            )
        )
    return tables


def _primary_keys(
    request: Request,
    source: Path | None,
    tables: list[RawTable],
    given: dict[str, dict],
    default_key: str | None,
) -> dict[str, tuple[str, ...]]:
    """The primary keys that the source declares, when a table needs one of them."""
    asked = [
        table
        for table in tables
        if table.needs_key
        and not default_key
        and not {"key", "query", "query_file"} & set(given.get(table.name, {}))
    ]
    if not (source and asked):
        return {}
    _, keys = source_keys(request, source)
    found = {}
    for table in asked:
        names = {column.lower(): column for column in table.columns}
        primary = keys.get(table.name, TableKeys()).primary
        # A part that the ingestion renames or leaves out is not found by its name.
        if primary and all(name.lower() in names for name in primary):
            found[table.name] = tuple(names[name.lower()] for name in primary)
    return found


def source_keys(
    request: Request, path: Path
) -> tuple[dict[str, str | None], dict[str, TableKeys]]:
    """Each raw table of the ingestion ``path`` -> its source table, and its keys."""
    declared = declared_keys(path, request.environment_file)
    if declared.error:
        request.dialog.tell(
            f"The keys of {path.parent.name} are not the ones that its source declares, "
            f"since it cannot be read: {declared.error}",
        )
    return (
        {identifier(name): table for name, table in declared.tables.items()},
        {identifier(name): keys for name, keys in declared.keys.items()},
    )


def _key(
    request: Request,
    table: RawTable,
    given: str | None,
    declared_key: tuple[str, ...] = (),
) -> tuple[str, ...]:
    """The columns of the key of ``table``, or none."""
    if not table.needs_key:
        return ()
    if given:
        return _key_columns(table, given)
    if declared_key:
        return declared_key
    names = {column.lower(): column for column in table.columns}
    guesses = ("id", f"{singular(table.name)}_id".lower())
    guess = next((names[name] for name in guesses if name in names), _NO_KEY)
    text = shown = (
        f"{table.name}: the columns of its key, to keep the last version of each row, "
        f"or {_NO_KEY}"
    )
    while True:
        answer = request.dialog.answer(shown, guess)
        # A wrong key loses rows: a guess is only for the user to confirm.
        if request.dialog.no_input or answer == _NO_KEY:
            return ()
        try:
            return _key_columns(table, answer)
        except ApplicationError as error:
            shown = f"{error}.\n{text}"


def _key_columns(table: RawTable, text: str) -> tuple[str, ...]:
    names = {column.lower(): column for column in table.columns}
    key = tuple(dict.fromkeys(filter(None, re.split(r"[,\s]+", text.lower()))))
    unknown = [name for name in key if name not in names]
    if unknown or not key:
        raise ApplicationError(
            f"{table.name}: the key {text!r} is not of its columns: "
            f"{', '.join(table.columns)}"
        )
    return tuple(names[name] for name in key)


def _last_versions(table: RawTable, key: tuple[str, ...], quote: str) -> str:
    """The ``SELECT`` of the last version of each row, or of all without a key."""

    def quoted(name: str) -> str:
        return f"{quote}{name.replace(quote, quote * 2)}{quote}"

    name = table.table if re.fullmatch(r"\w+", table.table) else quoted(table.table)
    raw = f"${{DEBUSSY__RAW_DATASET}}.{name}"
    columns = ",\n".join(f"  {quoted(column)}" for column in table.columns)
    # The names are quoted, and the user's own.
    select = f"SELECT\n{columns}\nFROM {raw}"
    if table.is_full_load and _LOADED_AT in table.added:
        return f"{_FULL_LOAD_NOTE}\n{select}\n{_last_load(table, raw)}"
    if not key:
        return f"{_NO_KEY_NOTE}\n{select}"
    order = [f"{at} DESC" for at in (_LOADED_AT, _WINDOW) if at in table.added]
    inner = "\n".join(f"  {line}" for line in columns.splitlines())
    return "\n".join(
        [
            _KEY_NOTE,
            f"SELECT\n{columns}",
            f"FROM (\n  SELECT\n{inner},",
            "    ROW_NUMBER() OVER (",
            f"      PARTITION BY {', '.join(quoted(column) for column in key)}",
            f"      ORDER BY {', '.join(order)}",
            "    ) AS version_number",
            f"  FROM {raw}",
            ") versions",
            "WHERE version_number = 1",
        ]
    )


def _last_load(table: RawTable, raw: str) -> str:
    """The condition of the rows of the last load."""
    last = f"(SELECT MAX({_LOADED_AT}) FROM {raw})"  # noqa: S608
    condition = f"WHERE {_LOADED_AT} = {last}"
    if _WINDOW not in table.added:
        return condition
    # Two loads may start in the same second.
    window = f"SELECT MAX({_WINDOW}) FROM {raw}"  # noqa: S608
    return f"{condition}\n  AND {_WINDOW} = (\n    {window}\n    {condition}\n  )"


# -- the user's SQL -------------------------------------------------------
def _own_query(name: str, options: dict) -> str | None:
    given = one_option(name, options, ("query", "query_file"))
    if given is None:
        return None
    text = options[given]
    return clean_query(name, read_query_file(text) if given == "query_file" else text)


def _asked(request: Request, movements: list) -> dict[str, dict]:
    """The names of the tables from the user's SQL, asked until an empty one."""
    dialog = request.dialog
    asked: dict[str, dict] = {}
    if request.given.movements:
        return asked
    text = "Table to write from your own SQL"
    if not movements:
        if dialog.no_input:
            raise RequestError(
                "Name an ingestion with {from_pipeline}, or the tables with "
                "{movements}",
                "from_pipeline",
                "movements",
            )
        asked[identifier(dialog.require(text, "movements"))] = {}
    taken = {movement.name for movement in movements}
    while name := identifier(dialog.answer(f"{text} (Enter: no more)", "")):
        if name in taken or name in asked:
            raise ApplicationError(f"More than one movement is named {name}")
        asked[name] = {}
    return asked


def _answered_query(request: Request, name: str) -> str:
    text = request.dialog.require(
        f"{name}: its SELECT, or a .sql file with it", "query", "query_file"
    )
    is_file = len(text.split()) == 1 and text.lower().endswith(".sql")
    return clean_query(name, read_query_file(text) if is_file else text)


# -- the pipeline ---------------------------------------------------------
def _movement(name: str, query: str, options: dict) -> SqlMovementParameters:
    table = options.get("destination") or f"${{DEBUSSY__TRUSTED_DATASET}}.{name}"
    return SqlMovementParameters(name=name, query=query, destination_table=table)


def _check(movements: list[SqlMovementParameters], catalog: str) -> None:
    """Refuse what the pipeline would, before its files are written."""
    try:
        movement_dependencies(
            [
                SqlMovementParameters(
                    name=movement.name,
                    query=os.path.expandvars(movement.query),
                    destination_table=os.path.expandvars(movement.destination_table),
                )
                for movement in movements
            ],
            catalog,
        )
    except ValueError as error:
        raise ApplicationError(str(error)) from None


def _sql_file(movement: SqlMovementParameters) -> str:
    return f"{SQL_FOLDER}/{movement.name}.sql"


def _composition(request: Request, movements: list[SqlMovementParameters]) -> str:
    lines = [
        "# SQL transformations written by `debussy new pipeline`: one table per movement.",
        "# Review them: they are yours to change. The order comes from the SQL.",
        "# Every key: https://github.com/debussy-labs/debussy/blob/main/docs/local.md"
        "#sql-transformations",
        f"composition_type: {request.type}",
        f"name: {request.name}",
        *request.header(("type:transformation",), "SQL transformations"),
        "movements:",
    ]
    for movement in movements:
        lines += [
            f"  - name: {yaml_scalar(movement.name)}",
            f"    query_file: {_sql_file(movement)}",
            f"    destination_table: {yaml_scalar(movement.destination_table)}",
        ]
    return "\n".join(lines) + "\n"
