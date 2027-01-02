"""A new ``dimensional_model``, from the keys of an ingestion's source or a data vault.

A table that others refer to is a dimension, and one that refers to others and has numbers
is a fact. The header of a fact is neither: see ``headers``. The user chooses among them.
"""

import re
from collections.abc import Callable, Iterable, Mapping
from os.path import relpath
from pathlib import Path

from debussy.application.errors import ApplicationError, RequestError
from debussy.application.new.headers import header_note, headers, with_header
from debussy.application.new.keys import (
    KeyedTable,
    definition_lines,
    find_model,
    flow,
    pipeline_folder,
    read_tables,
    refuse_movements,
    updated_at_lines,
)
from debussy.application.new.pipeline import PIPELINE_FILE, Request
from debussy.pipeline.data_transformation.modeling.config import read_vault
from debussy.pipeline.data_transformation.modeling.star import DimensionalModel
from debussy.pipeline.data_transformation.modeling.star_sql import (
    StarOverTables,
    StarOverVault,
    StarSql,
)
from debussy.pipeline.data_transformation.modeling.vault import DataVault

_NONE = "none"


def write(request: Request) -> dict[str, str]:
    """The files of the pipeline."""
    refuse_movements(request)
    given = request.given.from_vault
    if given and request.given.from_pipeline:
        raise RequestError(
            "Give {from_pipeline} or {from_vault}, not both",
            "from_pipeline",
            "from_vault",
        )
    lines = _over_vault(request, given) if given else _over_tables(request)
    text = "\n".join(
        [
            "# A star schema written by `debussy new pipeline`. Review it: it is yours to",
            "# change. Debussy writes the SQL: debussy plan <this file> --format sql.",
            "# Every key: https://github.com/debussy-labs/debussy/blob/main/docs/local.md"
            "#dimensional-models",
            f"composition_type: {request.type}",
            f"name: {request.name}",
            *request.header(("type:transformation",), "Star schema"),
            *lines,
        ]
    )
    request.dialog.tell(
        "The pipelines do not wait for each other: schedule this one for after what it "
        "reads.",
    )
    return {PIPELINE_FILE: f"{text}\n"}


def _choose(
    request: Request, what: str, names: Iterable[str], default: Iterable[str]
) -> list[str]:
    """The ones of ``names`` that the user wants as ``what``."""
    names = list(names)
    text = shown = f"{what}, of {', '.join(names)} (A,B or {_NONE})"
    while True:
        answer = request.dialog.answer(shown, ",".join(default) or _NONE)
        chosen = [name for name in re.split(r"[,\s]+", answer) if name]
        if chosen == [_NONE]:
            return []
        if not (unknown := [name for name in chosen if name not in names]):
            return list(dict.fromkeys(chosen))
        shown = f"Not one of them: {', '.join(unknown)}. {text}"


def _section(title: str, note: str, items: Mapping[str, dict], notes: Mapping) -> list:
    """A section of the model, each item with its comments before it."""
    if not items:
        return []
    lines = [f"# {note}", f"{title}:"]
    for name, item in items.items():
        lines += [f"  # {text}" for text in notes.get(name, ())]
        lines.append(f"  {name}:")
        lines += [f"    {key}: {flow(value)}" for key, value in item.items() if value]
    return lines


_DIMENSIONS_NOTE = (
    "What the reports group by, as it is now. is_inferred marks a late row."
)
_FACTS_NOTE = "What the reports add up. where: <condition> keeps only some rows."


class _Star:
    """Compiles what is proposed, to leave out what the model cannot have."""

    def __init__(self, compile_: Callable[[dict], StarSql], base: dict):
        self._compile = compile_
        self.base = base

    def error(self, dimensions: dict, facts: dict) -> str | None:
        try:
            values = {**self.base, "dimensions": dimensions, "facts": facts}
            self._compile(values).tables()
        except ValueError as error:
            return str(error)
        return None

    def add_dimensions(self, name: str, fact: dict, dimensions: dict) -> list[str]:
        """Point ``fact`` to every dimension it reaches, and say which are not clear."""
        notes = []
        fact["dimensions"] = []
        for dimension in dimensions:
            tried = {**fact, "dimensions": [*fact["dimensions"], dimension]}
            error = self.error(dimensions, {name: tried})
            if error is None:
                fact["dimensions"].append(dimension)
            elif "more than one way" in error:
                notes.append(f"TODO: {error.partition(': ')[2]}.")
        return notes

    def check(self, dimensions: dict, facts: dict) -> None:
        if error := self.error(dimensions, facts):
            raise ApplicationError(f"No star schema comes from this: {error}")


# -- over the raw tables --------------------------------------------------
def _over_tables(request: Request) -> list[str]:
    tables = {table.name: table for table in read_tables(request)}
    keyed = {name: table for name, table in tables.items() if table.key}
    if not keyed:
        raise ApplicationError(
            "No table has a key of one column: a star schema needs them"
        )
    referred = {name for table in keyed.values() for name in table.references.values()}
    guess = [
        name
        for name, table in keyed.items()
        if table.references and (table.has_numbers or name not in referred)
    ]
    facts = _choose(request, "Facts", keyed, guess)
    singulars = {name: table.singular for name, table in keyed.items()}
    header_of = headers(
        {
            table.singular: [singulars.get(of, of) for of in table.references.values()]
            for table in keyed.values()
        }
    )
    in_facts = {header_of.get(singulars[name]) for name in facts}
    others = [
        name for name in keyed if name not in facts and singulars[name] not in in_facts
    ]
    dimensions = _choose(request, "Dimensions", keyed, others)
    updated_at, updated_at_line = updated_at_lines(keyed.values())
    sources = {name: _source(table, keyed, updated_at) for name, table in keyed.items()}
    base = {"sources": sources}
    star = _Star(
        lambda values: StarOverTables(
            "raw", '"', DimensionalModel.load(values, Path(), "raw")
        ),
        base,
    )
    dims = {
        keyed[name].singular: {
            "from": name,
            "columns": _own_columns(keyed[name], keyed[name].singular),
        }
        for name in dimensions
    }
    found, notes = {}, {}
    for name in facts:
        table = keyed[name]
        fact = {"from": name, "dimensions": [], "columns": _own_columns(table, "")}
        about = []
        if header := _header_table(table, keyed, header_of, dimensions):
            about = _add_header(star, fact, table, header, header.name in facts)
        notes[table.singular] = [
            *about,
            *star.add_dimensions(table.singular, fact, dims),
        ]
        found[table.singular] = fact
    star.check(dims, found)
    return [
        *updated_at_line,
        *definition_lines(request, keyed.values()),
        "# The raw tables: the key of each one, and the tables that its columns refer to.",
        "sources:",
        *(
            line
            for name, table in tables.items()
            for line in _source_lines(table, sources.get(name))
        ),
        *_section("dimensions", _DIMENSIONS_NOTE, dims, {}),
        *_section("facts", _FACTS_NOTE, found, notes),
    ]


def _header_table(
    table: KeyedTable,
    keyed: Mapping[str, KeyedTable],
    header_of: Mapping[str, str],
    dimensions: list[str],
) -> KeyedTable | None:
    """The header of ``table``, unless the user wants a dimension of it."""
    name = header_of.get(table.singular)
    found = [
        keyed[of]
        for of in table.references.values()
        if of in keyed and keyed[of].singular == name and of not in dimensions
    ]
    return found[0] if len(found) == 1 else None  # two would not say which one


def _add_header(
    star: _Star, fact: dict, table: KeyedTable, header: KeyedTable, is_fact: bool
) -> list[str]:
    """Give ``fact`` the key and the columns of its header, and the note about them.

    One that is also a fact has its columns there, where a sum of them is right.
    """
    name = header.singular
    column = next(c for c, of in table.references.items() if of == header.name)
    own = {f"{name}_id": f"{table.name}.{column}", **_named(fact["columns"])}
    fact["columns"] = own
    if is_fact or not (more := _named(_own_columns(header, ""))):
        return []
    columns = with_header(own, name, more)
    if star.error({}, {table.singular: {**fact, "columns": columns}}):
        return []  # another table leads to the header too
    fact["columns"] = columns
    return [header_note(name)]


def _named(columns: Iterable[str]) -> dict[str, str]:
    return {column.partition(".")[2]: column for column in columns}


def _source(table: KeyedTable, keyed: Mapping, updated_at: str | None) -> dict:
    references = {
        column: name for column, name in table.references.items() if name in keyed
    }
    return {
        "table": table.raw.table,
        "key": table.key,
        **({"references": references} if references else {}),
        **(
            {"updated_at": table.changed}
            if updated_at and table.changed != updated_at
            else {}
        ),
    }


def _source_lines(table: KeyedTable, source: dict | None) -> list[str]:
    if source is None:
        return [f"  # TODO: {table.name} has no key of one column: it is left out."]
    return [
        *(f"  {line}" for line in table.todo),
        f"  {table.name}: {flow(source)}",
    ]


def _own_columns(table: KeyedTable, dimension: str) -> list[str]:
    taken = {f"{dimension}_id", "is_inferred"}
    return [
        f"{table.name}.{column}"
        for column in table.attributes
        if column.lower() not in taken
    ]


# -- over a data vault ----------------------------------------------------
def _over_vault(request: Request, given: str) -> list[str]:
    path = find_model(request, given, "data_vault")
    try:
        vault, begin = read_vault(path, request.environment_file)
    except ValueError as error:
        raise ApplicationError(str(error)) from None
    described = [
        key
        for key in vault.hubs
        if any(satellite.keys == (key,) for satellite in vault.satellites.values())
    ]
    driving = {key for link in vault.links.values() for key in link.driving}
    given_by_links = {
        key
        for link in vault.links.values()
        for key in link.keys
        if link.driving and key not in link.driving
    }
    guess = [key for key in described if key in driving and key not in given_by_links]
    facts = _choose(request, "Facts", described, guess)
    header_of = _headers_of(vault)
    in_facts = {header_of.get(key) for key in facts}
    others = [key for key in described if key not in facts and key not in in_facts]
    dimensions = _choose(request, "Dimensions", described, others)
    star = _Star(
        lambda values: StarOverVault(
            "raw",
            '"',
            DimensionalModel.load(values, Path(), "raw"),
            vault,
            begin,
        ),
        {"data_vault": str(path)},
    )
    dims = {key: {"key": key, **_said(vault, key, f"{key}_id")} for key in dimensions}
    found, notes = {}, {}
    for key in facts:
        header = header_of.get(key)
        keys = [header] if header and header not in dimensions else []
        through, note = links_to(vault, key, [*dimensions, *keys])
        found[key] = {
            "key": key,
            "through": through,
            "dimensions": [],
            "keys": keys,
            **_said(vault, key, ""),
        }
        if keys and header not in facts:
            more = _said(vault, keys[0], "")["columns"]
            columns = with_header(found[key]["columns"], keys[0], more)
            found[key]["columns"] = columns
            note = [*note, *([header_note(keys[0])] if more else [])]
        notes[key] = [*note, *star.add_dimensions(key, found[key], dims)]
    star.check(dims, found)
    return [
        f"data_vault: {flow(Path(relpath(path, pipeline_folder(request))).as_posix())}",
        *_section("dimensions", _DIMENSIONS_NOTE, dims, {}),
        *_section("facts", _FACTS_NOTE, found, notes),
    ]


def _headers_of(vault: DataVault) -> dict[str, str]:
    references: dict[str, list[str]] = {key: [] for key in vault.hubs}
    for link in vault.links.values():
        for key in link.driving:
            references[key] += [
                other for other in link.keys if other not in link.driving
            ]
    return headers(references)


def _said(vault: DataVault, key: str, taken: str) -> dict:
    """The columns of the satellites of ``key``: the first of them that has a value."""
    columns: dict[str, list[str]] = {}
    for name, satellite in vault.satellites.items():
        if satellite.keys == (key,):
            for column in satellite.columns:
                columns.setdefault(column.lower(), []).append(f"{name}.{column}")
    return {
        "columns": {
            name: found[0] if len(found) == 1 else found
            for name, found in columns.items()
            if name not in (taken, f"{key}_id", "is_inferred")
        }
    }


def links_to(
    vault: DataVault, start: str, wanted: Iterable[str]
) -> tuple[list[str], list[str]]:
    """The links from ``start`` to the keys that are ``wanted``, the nearest first.

    Also the notes of the keys that another link gives too.
    """
    given: dict[str, str | None] = {start: None}
    also: dict[str, list[str]] = {}
    order = []
    is_new = True
    while is_new:
        # The links of one step, so that a nearer one gives a key before a farther one.
        ready = [
            link
            for link in vault.links.values()
            if link.driving
            and link.name not in order
            and set(link.driving) <= set(given)
        ]
        is_new = bool(ready)
        for link in ready:
            order.append(link.name)
            for key in link.keys:
                if key in link.driving:
                    continue
                if key in given:
                    also.setdefault(key, []).append(link.name)
                else:
                    given[key] = link.name
    needed: set[str] = set()
    waiting = [key for key in wanted if key in given]
    for key in waiting:
        if (name := given[key]) and name not in needed:
            needed.add(name)
            waiting += vault.links[name].driving
    notes = [
        f"TODO: {key} is the one of the link {given[key]}, not of {', '.join(also[key])}: the "
        "first link that gives a key wins."
        for key in wanted
        if key in also and given[key]
    ]
    return [name for name in order if name in needed], notes
