"""A new pipeline of synthetic data, from the tables the user names.

Each table gets a key, its references, a first generator for each column
(``generators``), and the times an incremental ingestion reads.
"""

import math
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import yaml

from debussy.application.errors import ApplicationError, RequestError
from debussy.application.new.dialog import unset_connection
from debussy.application.new.generators import guess
from debussy.application.new.pipeline import (
    PIPELINE_FILE,
    Request,
    check_options,
    yaml_quoted,
)
from debussy.application.schema.definition import yaml_scalar
from debussy.core.contracts import types
from debussy.engine.synthetic.definitions import read_tables
from debussy.routing import rdbms

OPTIONS = ("columns", "references", "key", "rows", "per_day", "per_parent")
_OWN_VOLUME = ("rows", "per_day")
_TARGET_OPTIONS = ("destination_type", "connection")
DEFAULT_ROWS = 1000
MAX_PER_PARENT = 100
_KEY_TYPE = types.ColumnType("BIGINT")
_MOMENT = types.ColumnType("TIMESTAMP")
_CONNECTION_EXAMPLE = (
    '{{"type": "{type}", "host": "...", "user": "...", "password": "...", '
    '"database": "..."}}'
)
_SQLITE_EXAMPLE = '{"type": "sqlite", "path": "..."}'
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_NO_INTERVALS = (None, "@once", "@continuous")


@dataclass(frozen=True)
class NewTable:
    """A table as the user gave it."""

    name: str
    key: str
    columns: dict[str, types.ColumnType]
    references: tuple[str, ...]
    rows: int
    per_day: float
    #: How many rows each row of the first reference may have, instead of the two above.
    per_parent: tuple[int, ...] = ()

    @property
    def key_type(self) -> types.ColumnType:
        return self.columns.get(self.key, _KEY_TYPE)


def write(request: Request) -> dict[str, str]:
    """The files of the pipeline."""
    if request.schedule in _NO_INTERVALS:
        raise RequestError(
            "Synthetic data needs a {schedule} with intervals, such as @daily: each run "
            "writes the rows of one",
            "schedule",
        )
    given = request.given.movements
    defaults = request.given.movement_defaults
    options = [_with_defaults(movement, defaults) for movement in given]
    for table in options or [defaults]:
        check_options(request.type, table, (*_TARGET_OPTIONS, *OPTIONS))
    database = _database(request, options or [defaults])
    connection = _one("connection", options or [defaults]) or request.dialog.require(
        "Connection id, of a user that may create tables", "connection"
    )
    tables = (
        [_table(request, table) for table in options]
        if given
        else _asked(request, defaults)
    )
    text = _composition(request, database, connection, tables)
    try:
        read_tables(yaml.safe_load(text)["movements"])
    except ValueError as error:
        raise ApplicationError(str(error)) from None
    _explain(request, database, connection, text)
    return {PIPELINE_FILE: text}


def singular(name: str) -> str:
    """The English singular of ``name``, for the name of its key."""
    if name.endswith("ies"):
        return f"{name[:-3]}y"
    if re.search(r"(s|x|z|ch|sh)es$", name):
        return name[:-2]
    return name[:-1] if name.endswith("s") and not name.endswith("ss") else name


def read_columns(text: str) -> dict[str, types.ColumnType]:
    """The columns of ``name varchar(100), total decimal(10, 2)``."""
    found: dict[str, types.ColumnType] = {}
    # The commas outside of the parentheses.
    for item in re.split(r",(?![^(]*\))", text):
        name, _, kind = item.strip().partition(" ")
        if not _NAME.fullmatch(name) or not kind.strip():
            raise ApplicationError(
                f"{item.strip()!r} is not a column: give its name and type, such as "
                "name varchar(100)"
            )
        if name in found:
            raise ApplicationError(f"Two columns are named {name}")
        try:
            found[name] = types.parse(kind.strip())
        except ValueError as error:
            raise ApplicationError(f"Column {name}: {error}") from None
    return found


def read_range(text: str) -> tuple[int, ...]:
    """The numbers of ``1-5``, or of ``3``; none of an empty text."""
    if not text:
        return ()
    found = re.fullmatch(r"(\d+)(?:-(\d+))?", text.strip())
    low, high = (int(n) for n in (found[1], found[2] or found[1])) if found else (1, 0)
    if not low <= high or not 1 <= high <= MAX_PER_PARENT:
        raise ApplicationError(
            f"{text!r} is not a number of rows for each parent: give one, or a range "
            f"such as 1-5, up to {MAX_PER_PARENT}"
        )
    return tuple(range(low, high + 1))


def _names(text: str) -> tuple[str, ...]:
    return tuple(dict.fromkeys(filter(None, re.split(r"[,\s]+", text))))


def _with_defaults(movement: dict, defaults: dict) -> dict:
    """The options of a movement, whose own kind of volume replaces the default one."""
    ignored: tuple[str, ...] = ()
    if "per_parent" in movement:
        ignored = _OWN_VOLUME
    elif any(option in movement for option in _OWN_VOLUME):
        ignored = ("per_parent",)
    kept = {k: v for k, v in defaults.items() if k not in ignored}
    return {**kept, **movement}


def _one(option: str, tables: list[dict]) -> str | None:
    """The value of an option that is the same for the whole pipeline."""
    values = {table[option] for table in tables if table.get(option)}
    if len(values) > 1:
        raise RequestError(
            f"A pipeline has one {{{option}}}, not {', '.join(sorted(values))}", option
        )
    return values.pop() if values else None


def _database(request: Request, tables: list[dict]) -> str:
    names = rdbms.destinations()
    kinds = tuple(sorted(set(names.values())))
    kind = _one("destination_type", tables) or request.dialog.require(
        f"Destination type ({'/'.join(kinds)})", "destination_type"
    )
    if kind.lower() not in names:
        raise ApplicationError(f"{kind!r} is not one of {', '.join(kinds)}")
    return names[kind.lower()]


def _asked(request: Request, defaults: dict) -> list[NewTable]:
    """The tables, asked one by one until an empty name."""
    dialog = request.dialog
    if dialog.no_input:
        raise RequestError("Name the tables with {movements} NAME", "movements")
    tables: list[NewTable] = []
    name = dialog.require("Table name", "movements")
    while name:
        options = {"name": name, **defaults}
        if "columns" not in options:
            options["columns"] = _valid(
                lambda text: dialog.require(text, "columns"),
                "  Columns, as name type, ...",
                read_columns,
            )
        if tables and "references" not in options:
            names = ", ".join(table.name for table in tables)
            text = f"  Tables it references, of {names} (Enter: none)"
            options["references"] = dialog.answer(text, "")
        volume = ("per_parent", *_OWN_VOLUME)
        parents = _names(options.get("references") or "")
        if parents and not any(key in options for key in volume):
            text = (
                f"  Rows for each row of {parents[0]}, such as 1-5 (Enter: not by it)"
            )
            options["per_parent"] = _valid(
                lambda text: dialog.answer(text, ""), text, read_range
            )
        for option, text, default, kind in (
            ("rows", "  Rows at the start", DEFAULT_ROWS, int),
            ("per_day", "  New rows a day", 0, float),
        ):
            if option not in options and not options.get("per_parent"):
                options[option] = _number(request, text, default, kind)
        tables.append(_table(request, options))
        name = dialog.answer("Another table (Enter: no more)", "")
    return tables


def _valid(ask: Callable[[str], str], text: str, read: Callable) -> str:
    """An answer that ``read`` takes, asked again until it is one."""
    shown = text
    while True:
        answer = ask(shown)
        try:
            read(answer)
        except ApplicationError as error:
            shown = f"  {error}.\n{text}"
        else:
            return answer


def _number(request: Request, text: str, default: int, kind: Callable) -> Any:
    shown = text
    while True:
        answer = request.dialog.answer(shown, str(default))
        try:
            return kind(answer)
        except ValueError:
            shown = f"  {answer!r} is not a number.\n{text}"


def _table(request: Request, options: dict) -> NewTable:
    name = options["name"]
    if not _NAME.fullmatch(name):
        raise ApplicationError(
            f"{name!r} is not a table name: use letters, digits and _"
        )
    columns = options.get("columns") or request.dialog.require(
        f"{name}: columns, as name type, ...", "columns"
    )
    references = _names(options.get("references") or "")
    per_parent = read_range(options.get("per_parent") or "")
    if per_parent and any(option in options for option in _OWN_VOLUME):
        raise RequestError(
            f"{name}: give {{per_parent}}, or {{rows}} and {{per_day}}",
            "per_parent",
            *_OWN_VOLUME,
        )
    if per_parent and not references:
        raise RequestError(
            f"{name}: {{per_parent}} counts the rows of the first of its "
            "{references}",
            "per_parent",
            "references",
        )
    rows, per_day = options.get("rows", DEFAULT_ROWS), options.get("per_day", 0)
    if rows < 0 or not 0 <= per_day < math.inf or not rows + per_day:
        raise RequestError(
            f"{name}: {{rows}} and {{per_day}} must be 0 or more, and not both 0",
            *_OWN_VOLUME,
        )
    return NewTable(
        name=name,
        key=options.get("key") or f"{singular(name)}_id",
        columns=read_columns(columns),
        references=references,
        rows=rows,
        per_day=int(per_day) if per_day == int(per_day) else per_day,
        per_parent=per_parent,
    )


def _composition(
    request: Request, database: str, connection: str, tables: list[NewTable]
) -> str:
    named = {table.name: table for table in tables}
    if len(named) != len(tables):
        raise ApplicationError("Two tables have the same name")
    lines = [
        "# Synthetic data written by `debussy new pipeline`. Review the generators, first",
        "# the ones with a TODO: they were chosen by the name and the type of the column.",
        "# Every key: https://github.com/debussy-labs/debussy/blob/main/docs/local.md"
        "#synthetic-data",
        f"composition_type: {request.type}",
        f"name: {request.name}",
        "target:",
        f"  type: {database}",
        "  # The database, when the connection names none.",
        f"  name: {request.name}",
        f"  connection: {yaml_scalar(connection)}",
        "generator: {seed: 42, locale: en_US}",
        *request.header(
            (f"target:{database}", "type:generation"), f"Synthetic data in {database}"
        ),
        "  airflow:",
        "    # Every interval has to run, from the first one.",
        "    catchup: true",
        "movements:",
    ]
    for table in tables:
        lines += _table_lines(table, named)
    return "\n".join(lines) + "\n"


def _table_lines(table: NewTable, tables: dict[str, NewTable]) -> list[str]:
    foreign: dict[str, NewTable] = {}
    for reference in table.references:
        if reference not in tables:
            raise ApplicationError(
                f"{table.name} references {reference}, which is not one of the tables: "
                f"{', '.join(tables)}"
            )
        parent = tables[reference]
        own = f"parent_{parent.key}" if parent is table else parent.key
        if own in foreign or own == table.key:
            raise RequestError(
                f"{table.name}: the reference to {reference} needs the column {own}, "
                "which is another key: name the key of one of them with {key}",
                "key",
            )
        foreign[own] = parent
    columns = [_column(table.key, table.key_type, "{sequence: {}}")]
    columns += [
        _column(name, parent.key_type, "{reference: {}}")
        for name, parent in foreign.items()
    ]
    given = {"created_at": _MOMENT, "updated_at": _MOMENT}
    ordered = {k: v for k, v in table.columns.items() if k not in given}
    for name, kind in {**ordered, **given, **table.columns}.items():
        if name != table.key and name not in foreign:
            found = guess(table.name, name, kind)
            columns.append(_column(name, kind, found.generator, found.review))
    volume = f"initial: {table.rows}, history: 365d"
    if table.per_parent:
        values = ", ".join(str(number) for number in table.per_parent)
        volume = f"per_parent: {{movement: {table.references[0]}, values: [{values}]}}"
    elif table.per_day:
        volume += f", per_day: {{poisson: {{lam: {table.per_day}}}}}"
    lines = [f"  - name: {yaml_scalar(table.name)}", f"    primary_key: [{table.key}]"]
    if foreign:
        lines.append("    foreign_keys:")
        lines += [
            f"      - {{columns: [{name}], references: "
            f"{{movement: {parent.name}, columns: [{parent.key}]}}}}"
            for name, parent in foreign.items()
        ]
    return [*lines, f"    volume: {{{volume}}}", "    columns:", *columns]


def _column(
    name: str, kind: types.ColumnType, generator: str, review: str | None = None
) -> str:
    shown = yaml_quoted(str(kind)) if "," in str(kind) else str(kind)
    comment = f"  # TODO: {review}" if review else ""
    return (
        f"      - {{name: {yaml_scalar(name)}, type: {shown}, generator: {generator}}}"
        f"{comment}"
    )


def _explain(request: Request, database: str, connection: str, text: str) -> None:
    example = (
        _SQLITE_EXAMPLE
        if database == "sqlite"
        else _CONNECTION_EXAMPLE.format(type=database)
    )
    if unset := unset_connection(connection, example):
        request.dialog.connection_not_set(unset)
    if reviews := text.count("  # TODO: "):
        request.dialog.tell(f"Review the generators with a TODO: {reviews}.")
