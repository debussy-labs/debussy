"""The raw tables of the ingestions of a project, with the keys of their sources.

The primary and foreign keys come from the database, through the read-only connection of
the ingestion. What it does not declare is proposed from the names of the columns, for the
user to confirm: a wrong key loses rows.
"""

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from os.path import relpath
from pathlib import Path

import yaml

from debussy.application.errors import ApplicationError, RequestError
from debussy.application.new.ingestion import CHANGE_COLUMNS
from debussy.application.new.pipeline import PIPELINE_FILE, Request, identifier
from debussy.application.new.sql_transformation import (
    RawTable,
    find_ingestion,
    ingestions,
    raw_tables,
    source_keys,
)
from debussy.application.new.synthetic import singular
from debussy.application.schema import DEFINITIONS_FOLDER
from debussy.engine.source import TableKeys
from debussy.routing.query import split_name

_NONE = "none"
_NUMBER = re.compile(r"SMALLINT|INTEGER|BIGINT|DECIMAL|REAL|DOUBLE")


@dataclass(frozen=True)
class KeyedTable:
    """A raw table, its key, and the tables that its foreign keys name."""

    #: Its name in the model: no other table of the ingestions has it.
    name: str
    raw: RawTable
    #: The folder of its table definition, when it is where `debussy schema` writes it.
    definitions: Path | None
    keys: TableKeys
    #: Each foreign key -> the ``name`` of the table.
    references: Mapping[str, str] = field(default_factory=dict)
    #: What was proposed from names, and that nobody confirmed.
    guesses: tuple[str, ...] = ()

    @property
    def key(self) -> str | None:
        """Its primary key, when it is one column."""
        return self.keys.primary[0] if len(self.keys.primary) == 1 else None

    @property
    def singular(self) -> str:
        return singular(self.name)

    @property
    def thing(self) -> str:
        """What a row is of, by the name of its table: ``customer`` for ``customers``."""
        return singular(_table_name(self.raw))

    @property
    def changed(self) -> str | None:
        """The column with the source's time of each version of a row."""
        names = {column.lower(): column for column in self.raw.columns}
        # The time when a row was created does not order its versions.
        found = (names.get(name) for name in CHANGE_COLUMNS if name != "created_at")
        return next(filter(None, found), None)

    @property
    def attributes(self) -> list[str]:
        """The columns that are not of a key, nor of the loads."""
        left_out = {*self.keys.primary, *self.references, self.changed}
        return [column for column in self.raw.columns if column not in left_out]

    @property
    def has_numbers(self) -> bool:
        return any(
            _NUMBER.match(self.raw.types.get(column, "")) for column in self.attributes
        )

    @property
    def todo(self) -> list[str]:
        """The comment above it, when something was guessed."""
        if not self.guesses:
            return []
        found = ", ".join(self.guesses)
        return [f"# TODO: guessed from the names of the columns: {found}."]


def flow(value) -> str:
    """``value`` as YAML in one line."""
    text = yaml.safe_dump(
        value, default_flow_style=True, sort_keys=False, width=float("inf")
    )
    return text.strip().removesuffix("\n...")


def refuse_movements(request: Request) -> None:
    if request.given.movements or request.given.movement_defaults:
        raise RequestError(
            f"{{movements}} and its options are not for a {request.type}: its tables "
            "come from the model",
            "movements",
        )


def read_tables(request: Request) -> list[KeyedTable]:
    """The tables of every ingestion that the command names, or asks for."""
    found = ingestions(request)
    given = request.given.from_pipeline
    if not given:
        text = f"Ingestions to start from, of {', '.join(found) or 'none'} (A,B)"
        answer = request.dialog.answer(text, ",".join(found))
        given = [name for name in re.split(r"[,\s]+", answer) if name]
    if not given:
        raise RequestError(
            "Name an ingestion of the project with {from_pipeline}", "from_pipeline"
        )
    read = [_read(request, find_ingestion(name, found)) for name in given]
    tables = [table for tables in read for table in tables]
    names = [table.name for table in tables]
    twice = {name for name in names if names.count(name) > 1}
    named = [_named_apart(tables, twice) for tables in read]
    return [
        _asked(
            request,
            table,
            own,
            [t for other in named if other is not own for t in other],
        )
        for own in named
        for table in own
    ]


def _table_name(raw: RawTable) -> str:
    name = identifier(raw.name).lower()
    return f"t_{name}" if name[0].isdigit() else name


def _named_apart(tables: list[KeyedTable], twice: set[str]) -> list[KeyedTable]:
    """The tables of an ingestion, with another name where two ingestions have one."""
    names = {
        table.name: identifier(table.raw.table).lower()
        if table.name in twice
        else table.name
        for table in tables
    }
    return [
        replace(
            table,
            name=names[table.name],
            references={key: names[name] for key, name in table.references.items()},
        )
        for table in tables
    ]


def _read(request: Request, path: Path) -> list[KeyedTable]:
    tables = raw_tables(request, path)
    sources, declared = source_keys(request, path)
    names = {_lower(source): name for name, source in sources.items() if source}
    folder = path.parent / DEFINITIONS_FOLDER
    has_definitions = all((folder / f"{table.name}.yaml").is_file() for table in tables)
    by_name = {table.name: _table_name(table) for table in tables}
    found = []
    for table in tables:
        columns = {column.lower(): column for column in table.columns}
        keys = declared.get(table.name, TableKeys())
        primary = tuple(columns.get(name.lower(), "") for name in keys.primary)
        named = {name.lower(): of for name, of in keys.references.items()}
        references = {
            column: by_name[target]
            for lower, column in columns.items()
            if lower in named and (target := _target(named[lower], names))
        }
        found.append(
            KeyedTable(
                name=_table_name(table),
                raw=table,
                definitions=folder if has_definitions else None,
                keys=TableKeys(primary if all(primary) else ()),
                references=references,
            )
        )
    return found


def _lower(table: str) -> tuple[str | None, str]:
    schema, name = split_name(table)
    return schema and schema.lower(), name.lower()


def _target(
    reference: tuple[str | None, str], names: Mapping[tuple[str | None, str], str]
) -> str | None:
    """The movement that ingests the table of ``reference``, if one does."""
    schema, table = (part and part.lower() for part in reference)
    found = [
        movement
        for (other, name), movement in names.items()
        if name == table and (schema is None or other is None or schema == other)
    ]
    return found[0] if len(found) == 1 else None


# -- what the source does not declare -------------------------------------
def _asked(
    request: Request,
    table: KeyedTable,
    own: list[KeyedTable],
    others: list[KeyedTable],
) -> KeyedTable:
    """``table`` with the keys that the names of its columns say, once confirmed.

    ``own`` are the tables of its ingestion, and ``others`` the ones of the others: no
    database declares a key of another one.
    """
    guesses = []
    dialog = request.dialog
    if not table.keys.primary:
        guess = _guess_key(table)
        key = _ask_column(request, table, guess)
        table = replace(table, keys=TableKeys((key,) if key else ()))
        if key and dialog.no_input:
            guesses.append(f"the key {key}")
    declares = any(other.references for other in own)
    candidates = others if declares else [*others, *own]
    for column, name in _guess_references(table, candidates).items():
        text = f"{table.name}.{column} is of the table, or {_NONE}"
        choices = (*(other.name for other in candidates), _NONE)
        answer = dialog.choose(text, name, choices, shown=False)
        if answer == _NONE:
            continue
        table = replace(table, references={**table.references, column: answer})
        if dialog.no_input:
            guesses.append(f"{column} of {answer}")
    return replace(table, guesses=tuple(guesses))


def _guess_key(table: KeyedTable) -> str | None:
    columns = {column.lower(): column for column in table.raw.columns}
    return next(
        (columns[name] for name in ("id", f"{table.thing}_id") if name in columns), None
    )


def _ask_column(request: Request, table: KeyedTable, guess: str | None) -> str | None:
    columns = {column.lower(): column for column in table.raw.columns}
    text = shown = f"{table.name}: the column of its key, or {_NONE}"
    while True:
        answer = request.dialog.answer(shown, guess or _NONE)
        if answer == _NONE:
            return None
        if answer.lower() in columns:
            return columns[answer.lower()]
        shown = f"{answer!r} is not one of {', '.join(columns.values())}. {text}"


def _guess_references(
    table: KeyedTable, candidates: Iterable[KeyedTable]
) -> dict[str, str]:
    """The columns with the name of another table and ``_id``, such as ``city_id``."""
    names = {f"{other.thing}_id": other.name for other in candidates}
    return {
        column: names[column.lower()]
        for column in table.raw.columns
        if column.lower() in names
        and column not in table.keys.primary
        and column not in table.references
        and names[column.lower()] != table.name
    }


# -- the pipeline ---------------------------------------------------------
def definition_lines(request: Request, tables: Iterable[KeyedTable]) -> list[str]:
    """``table_definitions``, when every ingestion has them where they are expected."""
    tables = list(tables)
    if not all(table.definitions for table in tables):
        return []
    folder = pipeline_folder(request)
    begins = {
        table.raw.begins: Path(relpath(table.definitions, folder)).as_posix()
        for table in tables
        if table.definitions
    }
    return [
        "# debussy validate checks every column against the definitions of the raw tables.",
        "table_definitions:",
        *(f"  {flow(begin)}: {flow(path)}" for begin, path in begins.items()),
    ]


def pipeline_folder(request: Request) -> Path:
    return request.pipelines / request.given.id


def updated_at_lines(tables: Iterable[KeyedTable]) -> tuple[str | None, list[str]]:
    """The column of most tables with the time of a version, and its line in the YAML."""
    names = [table.changed for table in tables if table.changed]
    if not names:
        return None, []
    column = max(dict.fromkeys(names), key=names.count)
    return column, [
        "# The source's time of each version of a row.",
        f"updated_at: {flow(column)}",
    ]


def find_model(request: Request, given: str, kind: str) -> Path:
    """The YAML file of the pipeline ``given``, of type ``kind``."""
    from debussy.core.config.loading import composition_type_of

    path = request.pipelines / given / PIPELINE_FILE
    for candidate in (path, Path(given)):
        if candidate.is_file() and composition_type_of(candidate) == kind:
            return candidate.resolve()
    raise ApplicationError(f"{given!r} is not a {kind} of the project")
