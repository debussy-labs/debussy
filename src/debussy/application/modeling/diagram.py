"""The diagram of a model, as data: its tables, their columns and the lines between them.

A pipeline that declares a model gives the tables that it writes, and a source the ones
that it has, with the keys that the database declares. The warehouse is in ``warehouse``.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from debussy.application.browser import Database, open_database
from debussy.application.environment import pipeline_environment_file
from debussy.core.config.loading import composition_type_of
from debussy.core.contracts.types import NativeColumn
from debussy.engine.source import Source, SourceError
from debussy.pipeline.data_transformation.modeling.config import (
    ConfigDataVault,
    ConfigDimensionalModel,
)
from debussy.pipeline.data_transformation.modeling.star import Dimension, Fact
from debussy.pipeline.data_transformation.modeling.star_sql import (
    StarOverTables,
    StarOverVault,
)
from debussy.pipeline.data_transformation.modeling.vault import (
    DataVault,
    Satellite,
    key_column,
)
from debussy.pipeline.data_transformation.modeling.vault_sql import VaultSql

#: The most tables of a database in one diagram: each one is asked to the database.
MOST_TABLES = 60


class Role(StrEnum):
    """What a table is in its model."""

    TABLE = "Table"
    HUB = "Hub"
    LINK = "Link"
    SATELLITE = "Satellite"
    REFERENCE = "Reference table"
    DIMENSION = "Dimension"
    FACT = "Fact"


@dataclass(frozen=True)
class Column:
    name: str
    #: The type, when the database says it.
    type: str = ""
    #: Whether it is of the primary key.
    is_key: bool = False


@dataclass(frozen=True)
class DiagramTable:
    """A table, whose ``name`` no other table of the diagram has."""

    name: str
    role: Role
    columns: tuple[Column, ...]
    #: What it is drawn with: the layer and the dataset of a table of the warehouse.
    group: str = ""


@dataclass(frozen=True)
class Relation:
    """``column`` of the table ``start`` names a row of the table ``end``."""

    start: str
    column: str
    end: str


@dataclass(frozen=True)
class Diagram:
    tables: tuple[DiagramTable, ...]
    relations: tuple[Relation, ...] = ()
    #: How many tables are not in it, because they are too many.
    left_out: int = 0


# -- of a pipeline --------------------------------------------------------
MODELS = {"data_vault": ConfigDataVault, "dimensional_model": ConfigDimensionalModel}


def pipeline_diagram(path: Path, environment_file: str | None = None) -> Diagram | None:
    """The tables of the model of the pipeline in ``path``, or ``None`` without one."""
    config = MODELS.get(composition_type_of(path) or "")
    if config is None:
        return None
    return model_diagram(
        config.read_model(path, pipeline_environment_file(path, environment_file))
    )


def model_diagram(model) -> Diagram:
    """The tables that ``model`` writes."""
    if isinstance(model, VaultSql):
        return _vault(model.vault)
    return _star(model)


def _columns(keys: Iterable[str], others: Iterable[str]) -> tuple[Column, ...]:
    """Each name once, in any case, as in a table."""
    found: dict[str, Column] = {}
    for names, is_key in ((keys, True), (others, False)):
        for name in names:
            found.setdefault(name.lower(), Column(name, is_key=is_key))
    return tuple(found.values())


def _vault(vault: DataVault) -> Diagram:
    tables = []
    relations = []
    for key in vault.hubs:
        columns = _columns([key_column(key)], ["load_date", "record_source"])
        tables.append(DiagramTable(f"hub_{key}", Role.HUB, columns))
    for link in vault.links.values():
        name = f"link_{link.name}"
        current = ["is_current"] if link.driving else []
        added = ["load_date", *current, "record_source"]
        columns = _columns(map(key_column, link.keys), added)
        tables.append(DiagramTable(name, Role.LINK, columns))
        relations += [
            Relation(name, key_column(key), f"hub_{key}") for key in link.keys
        ]
    for satellite in vault.satellites.values():
        name = f"sat_{satellite.name}"
        tables.append(DiagramTable(name, Role.SATELLITE, _satellite(satellite)))
        # The keys of a link are one line to it, not one to each hub.
        of = f"link_{satellite.link}" if satellite.link else f"hub_{satellite.keys[0]}"
        relations.append(Relation(name, key_column(satellite.keys[0]), of))
        relations += _codes(name, satellite.references)
    for table in vault.reference_tables.values():
        name = f"ref_{table.name}"
        columns = _columns([table.key], table.columns)
        tables.append(DiagramTable(name, Role.REFERENCE, columns))
        relations += _codes(name, table.references)
    return Diagram(tuple(tables), tuple(relations))


def _satellite(satellite: Satellite) -> tuple[Column, ...]:
    updated_at = ["source_updated_at"] if satellite.source.updated_at else []
    return _columns(
        [*map(key_column, satellite.keys), "version_number"],
        [*satellite.columns, "load_date", *updated_at, "record_source"],
    )


def _codes(table: str, references: Mapping[str, str]) -> list[Relation]:
    return [
        Relation(table, column, f"ref_{code}") for column, code in references.items()
    ]


def _star(star: StarOverTables | StarOverVault) -> Diagram:
    tables = []
    relations = []
    for name, dimension in star.dimensions.items():
        columns = _columns([key_column(name)], [*dimension.columns, "is_inferred"])
        tables.append(DiagramTable(f"dim_{name}", Role.DIMENSION, columns))
    for name, fact in star.model.facts.items():
        key = _key_of(star, fact)
        others = [*map(key_column, (*fact.keys, *fact.dimensions)), *fact.columns]
        columns = _columns([key], others)
        tables.append(DiagramTable(f"fact_{name}", Role.FACT, columns))
        relations += [
            Relation(f"fact_{name}", key_column(dimension), f"dim_{dimension}")
            for dimension in fact.dimensions
        ]
    return Diagram(tuple(tables), tuple(relations))


def _key_of(star: StarOverTables | StarOverVault, fact: Dimension | Fact) -> str:
    if isinstance(star, StarOverVault):
        return key_column(fact.start)
    return star.model.sources[fact.start].key


# -- of a source ----------------------------------------------------------
def source_diagram(database: Database, containing: str = "") -> Diagram:
    """The tables of a source whose names have ``containing``, and their keys."""
    schema = database.schema or None
    with open_database(database) as source:
        wanted = containing.lower()
        names = [name for name in source.tables(schema) if wanted in name.lower()]
        shown = names[:MOST_TABLES]
        found = [_table(source, schema, name, set(shown)) for name in shown]
    return Diagram(
        tuple(table for table, _ in found),
        tuple(relation for _, relations in found for relation in relations),
        left_out=len(names) - len(shown),
    )


def _table(
    source: Source, schema: str | None, name: str, others: set[str]
) -> tuple[DiagramTable, list[Relation]]:
    """A table of the source, and its lines to the ``others``."""
    keys = source.keys(name, schema)
    quoted = source.quote(name)
    if schema:
        quoted = f"{source.quote(schema)}.{quoted}"
    try:
        described = source.describe_table(quoted)
    except SourceError:  # the user may not read it: its name is still of use
        described = []
    columns = [
        Column(column.name, _type(column), column.name in keys.primary)
        for column in described
    ]
    relations = [
        Relation(name, column, table)
        for column, (of, table) in keys.references.items()
        if table in others and (of is None or schema is None or of == schema)
    ]
    return DiagramTable(name, Role.TABLE, tuple(columns)), relations


def _type(column: NativeColumn) -> str:
    """Its type as the database has it, such as ``decimal(10, 2)``."""
    name = column.type.lower()
    if "time" in name:  # some databases say its digits
        return name
    if column.precision is not None and column.scale is not None:
        # The type of a whole number has its digits too, which say nothing new.
        return f"{name}({column.precision}, {column.scale})" if column.scale else name
    if column.length is not None and column.length > 0:
        return f"{name}({column.length})"
    return name
