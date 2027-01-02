"""A data vault as its YAML declares it: sources, links, satellites, reference tables."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path

from debussy.core.contracts.table import Table
from debussy.pipeline.data_transformation.modeling import declaration

#: The keys of the YAML that declare the model.
KEYS = (
    "sources",
    "links",
    "satellites",
    "reference_tables",
    "updated_at",
    "table_definitions",
    "prefix",
    "dataset",
)
#: The columns that the vault adds to what the sources have, in its tables or queries.
ADDED = (
    "load_date",
    "load_number",
    "record_source",
    "source_updated_at",
    "version_number",
)


def key_column(key: str) -> str:
    """The column of the business key ``key`` in every table of the vault."""
    return f"{key}_id"


@dataclass(frozen=True)
class Source:
    """A raw table: the business keys it has, and the columns it is known to have.

    ``known`` is None when the project has no definition of the table.
    """

    name: str
    keys: Mapping[str, str]
    updated_at: str | None = None
    known: frozenset[str] | None = None

    def has(self, column: str) -> bool:
        return self.known is not None and column.lower() in self.known

    def check(self, column: str, where: str) -> None:
        """Refuse a ``column`` that the definition of the table does not have."""
        if self.known is not None and column.lower() not in self.known:
            raise ValueError(f"{where}: {self.name} has no column {column}")


@dataclass(frozen=True)
class Link:
    """Business keys that relate, in a source.

    ``driving`` are the keys that have one of the others at a time.
    """

    name: str
    source: Source
    keys: tuple[str, ...]
    driving: tuple[str, ...] = ()


@dataclass(frozen=True)
class Satellite:
    """What a source says of a key, or of the keys of ``link``, with its history.

    ``references`` has the columns that are the key of a reference table -> its name.
    """

    name: str
    source: Source
    keys: tuple[str, ...]
    columns: Mapping[str, str]
    references: Mapping[str, str]
    link: str | None = None


@dataclass(frozen=True)
class ReferenceTable:
    """Codes and their descriptions, with their current values."""

    name: str
    source: Source
    key: str
    columns: Mapping[str, str]
    references: Mapping[str, str]


@dataclass(frozen=True)
class DataVault:
    """The model. The hubs are the business keys that the sources have."""

    sources: Mapping[str, Source]
    links: Mapping[str, Link]
    satellites: Mapping[str, Satellite]
    reference_tables: Mapping[str, ReferenceTable]

    @cached_property
    def hubs(self) -> dict[str, list[Source]]:
        """Each business key -> the sources that have it."""
        found: dict[str, list[Source]] = {}
        for source in self.sources.values():
            for key in source.keys:
                found.setdefault(key, []).append(source)
        return found

    @classmethod
    def load(cls, values: Mapping, folder: Path) -> "DataVault":
        """The model that ``values``, the keys of the YAML, declare.

        ``folder`` is the pipeline's: ``table_definitions`` is relative to it.
        """
        folders = definition_folders(values, folder)
        sources = {
            name: _source(name, item, values.get("updated_at"), folders)
            for name, item in declaration.section(
                values, "sources", any_name=True
            ).items()
        }
        links = {
            name: _link(name, item, sources)
            for name, item in declaration.section(values, "links").items()
        }
        codes = declaration.section(values, "reference_tables")
        vault = cls(
            sources=sources,
            links=links,
            satellites={
                name: _satellite(name, item, sources, links, codes)
                for name, item in declaration.section(values, "satellites").items()
            },
            reference_tables={
                name: _reference_table(name, item, sources, codes)
                for name, item in codes.items()
            },
        )
        if not vault.hubs:
            raise ValueError("sources: at least one table needs keys")
        if both := sorted(set(vault.satellites) & set(codes)):
            raise ValueError(
                f"reference_tables.{both[0]}: a satellite has this name, and a column "
                "has to be of one of them"
            )
        return vault


@dataclass(frozen=True)
class DefinitionFolder:
    """A folder of table definitions, each in a file with the name of its raw table.

    With ``begins``, the names of the files are without it: ``orders.yaml`` for the raw
    table ``mysql_shop_orders``, when it is ``mysql_shop``.
    """

    path: Path
    begins: str = ""

    def file(self, table: str) -> Path | None:
        if self.begins and not table.startswith(f"{self.begins}_"):
            return None
        name = table[len(self.begins) + 1 :] if self.begins else table
        path = self.path / f"{name}.yaml"
        return path if path.is_file() else None


def definition_folders(values: Mapping, folder: Path) -> list[DefinitionFolder]:
    """The folders of ``table_definitions``, which are relative to ``folder``.

    They are one, a list, or ``{how the raw tables' names begin: folder}``.
    """
    where = "table_definitions"
    folders = values.get(where)
    if isinstance(folders, dict):
        return [
            DefinitionFolder(folder / declaration.text(path, where), begins)
            for begins, path in declaration.section(
                values, where, any_name=True
            ).items()
        ]
    if isinstance(folders, str):
        folders = [folders]
    return [
        DefinitionFolder(folder / name)
        for name in declaration.names(folders or [], where)
    ]


def _known_columns(
    name: str, folders: Sequence[DefinitionFolder], where: str
) -> frozenset[str] | None:
    """The columns of the definition of the raw table ``name``, in lower case."""
    if not folders:
        return None
    for folder in folders:
        if path := folder.file(name):
            table = Table.load_from_file(str(path))
            return frozenset(field.name.lower() for field in table.schema.fields)
    raise ValueError(
        f"{where}: there is no definition of {name} in table_definitions: "
        f"{', '.join(str(folder.path) for folder in folders)}"
    )


def _source(name: str, item, updated_at, folders: Sequence[DefinitionFolder]) -> Source:
    where = f"sources.{name}"
    values = declaration.fields(item, where, (), ("keys", "updated_at"))
    keys = {
        key: declaration.text(column, f"{where}.keys.{key}")
        for key, column in declaration.section(values, "keys", f"{where}.").items()
    }
    updated_at = values.get("updated_at", updated_at)
    return raw_table(name, keys, updated_at, folders, where)


def raw_table(
    name: str,
    keys: Mapping[str, str],
    updated_at,
    folders: Sequence[DefinitionFolder],
    where: str,
) -> Source:
    """The raw table ``name``, with its columns checked against its definition."""
    if updated_at is not None:
        declaration.text(updated_at, f"{where}.updated_at")
    source = Source(name, keys, updated_at, _known_columns(name, folders, where))
    for column in (*keys.values(), *([updated_at] if updated_at else [])):
        source.check(column, where)
    return source


def _from(values: dict, sources: Mapping[str, Source], where: str) -> Source:
    return sources[declaration.one_of(values["from"], sources, f"{where}.from")]


def _keys(value, source: Source, where: str) -> tuple[str, ...]:
    keys = declaration.names(value, where)
    for key in keys:
        declaration.one_of(key, source.keys, f"{where}, the keys of {source.name}")
    return keys


def _link(name: str, item, sources: Mapping[str, Source]) -> Link:
    where = f"links.{name}"
    values = declaration.fields(item, where, ("from", "keys"), ("driving",))
    source = _from(values, sources, where)
    keys = _keys(values["keys"], source, f"{where}.keys")
    if len(keys) < 2:
        raise ValueError(f"{where}.keys: a link has two keys or more")
    driving = declaration.names(values.get("driving") or [], f"{where}.driving")
    for key in driving:
        declaration.one_of(key, keys, f"{where}.driving")
    if len(driving) == len(keys):
        raise ValueError(f"{where}.driving has every key: name the ones that decide")
    return Link(name, source, keys, driving)


def _columns(value, source: Source, taken: Sequence[str], where: str) -> dict[str, str]:
    columns = declaration.columns(value, where)
    for new, column in columns.items():
        source.check(column, where)
        if new.lower() in taken:
            raise ValueError(
                f"{where}: the vault has a column {new} of its own: give this one "
                f"another name, with {{new_name: {column}}}"
            )
    return columns


def _satellite(
    name: str,
    item,
    sources: Mapping[str, Source],
    links: Mapping[str, Link],
    codes: Mapping,
) -> Satellite:
    where = f"satellites.{name}"
    values = declaration.fields(
        item, where, ("from", "columns"), ("key", "link", "references")
    )
    source = _from(values, sources, where)
    if bool(values.get("key")) == bool(values.get("link")):
        raise ValueError(f"{where}: give a key or a link")
    if values.get("link"):
        link = declaration.one_of(values["link"], links, f"{where}.link")
        keys = _keys(list(links[link].keys), source, f"{where}.link")
    else:
        keys = _keys([values["key"]], source, f"{where}.key")
    taken = (*ADDED, *map(key_column, keys))
    columns = _columns(values["columns"], source, taken, f"{where}.columns")
    references = _references(values, columns, codes, where)
    link = values.get("link")
    return Satellite(name, source, keys, columns, references, link)


def _references(
    values: Mapping, columns: Iterable[str], codes: Mapping, where: str
) -> dict[str, str]:
    """The columns that name a row of a reference table."""
    references = declaration.section(values, "references", f"{where}.", any_name=True)
    for column, table in references.items():
        declaration.one_of(column, columns, f"{where}.references")
        declaration.one_of(table, codes, f"{where}.references.{column}")
    return references


def _reference_table(
    name: str, item, sources: Mapping[str, Source], codes: Mapping
) -> ReferenceTable:
    where = f"reference_tables.{name}"
    values = declaration.fields(
        item, where, ("from", "key", "columns"), ("references",)
    )
    source = _from(values, sources, where)
    key = declaration.text(values["key"], f"{where}.key")
    source.check(key, f"{where}.key")
    columns = _columns(values["columns"], source, (key.lower(),), f"{where}.columns")
    references = _references(values, columns, codes, where)
    return ReferenceTable(name, source, key, columns, references)
