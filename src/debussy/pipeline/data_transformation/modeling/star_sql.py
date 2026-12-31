"""The ``SELECT`` of each table of a dimensional model.

A dimension also has the keys that only the facts know (``is_inferred``), and a fact
keeps every row, so that a fact that arrives before its dimension is not lost.
"""

from abc import abstractmethod
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from functools import cached_property

from debussy.pipeline.data_transformation.modeling import declaration
from debussy.pipeline.data_transformation.modeling.joins import Joins, Node
from debussy.pipeline.data_transformation.modeling.sql import (
    SqlWriter,
    indented,
    lines,
)
from debussy.pipeline.data_transformation.modeling.star import (
    Dimension,
    DimensionalModel,
    Fact,
    SourceTable,
)
from debussy.pipeline.data_transformation.modeling.vault import (
    ADDED,
    DataVault,
    Link,
    Satellite,
    key_column,
)

#: The alias of the keys that a dimension has a row for.
_ALL_KEYS = "all_keys"


@dataclass(frozen=True)
class StarSql(SqlWriter):
    """Writes the SQL of the tables of ``model``."""

    model: DimensionalModel

    def tables(self) -> dict[str, str]:
        """The name of each table -> its ``SELECT``."""
        return {
            **{f"dim_{name}": self.dimension(d) for name, d in self.dimensions.items()},
            **{f"fact_{name}": self.fact(f) for name, f in self.model.facts.items()},
        }

    @property
    def dimensions(self) -> Mapping[str, Dimension]:
        return self.model.dimensions

    @abstractmethod
    def dimension(self, dimension: Dimension) -> str: ...

    @abstractmethod
    def fact(self, fact: Fact) -> str: ...

    def _select(
        self,
        joins: Joins,
        table: Dimension,
        keys: Iterable[tuple[str, str]],
        after: Iterable[tuple[str, str]] = (),
        where: Iterable[str] = (),
    ) -> str:
        """``keys``, the columns of ``table`` and ``after``: pairs of name and SQL."""
        selected: dict[str, str] = {}
        columns = [
            (name, joins.expression(expression))
            for name, expression in table.columns.items()
        ]
        for name, sql in (*keys, *columns, *after):
            if selected.setdefault(name.lower(), f"{sql} AS {self.name(name)}") != (
                f"{sql} AS {self.name(name)}"
            ):
                raise ValueError(f"{joins.where} has two columns {name}")
        filters = "\n  AND ".join(where)
        return (
            f"SELECT\n  {lines(selected.values(), 2)}\n{joins.render()}"
            f"{filters and f'{chr(10)}WHERE {filters}'}"
        )


@dataclass(frozen=True)
class StarOverTables(StarSql):
    """A model over raw tables, or over others with one row for each key."""

    def _read(self, source: SourceTable, columns: Iterable[str]) -> str:
        if source.raw is None:
            return source.table
        order = self.versions(source.raw, last_first=True)
        return self.last(self.table(source.raw), [source.key], columns, order)

    @cached_property
    def _nodes(self) -> dict[str, Node]:
        return {
            source.name: Node(
                source.name,
                f"source_{source.name}",
                source.key,
                lambda columns, source=source: self._read(source, columns),
                source.references,
                source.raw.known if source.raw else None,
            )
            for source in self.model.sources.values()
        }

    def _start(self, table: Dimension, where: str) -> Node:
        return self._nodes[
            declaration.one_of(table.start, self._nodes, f"{where}.from")
        ]

    def dimension(self, dimension: Dimension) -> str:
        where = f"dimensions.{dimension.name}"
        node = self._start(dimension, where)
        key = f"{self.name(_ALL_KEYS)}.{self.name(node.key)}"
        own = f"{self.name(node.alias)}.{self.name(node.key)}"
        joins = Joins(
            where, self.name, self._nodes, {node.name: lambda: f"{own} = {key}"}
        )
        joins.add(_ALL_KEYS, self._all_keys(node))
        inferred = joins.column(node.name, node.key)
        return self._select(
            joins,
            dimension,
            [(key_column(dimension.name), key)],
            [
                (
                    "is_inferred",
                    f"CASE WHEN {inferred} IS NULL THEN TRUE ELSE FALSE END",
                )
            ],
        )

    def _all_keys(self, node: Node) -> str:
        """The keys of ``node``, and the ones that only its references know."""
        key = self.name(node.key)
        tables = [(key, node.read([node.key]))] + [
            (self.name(column), other.read(dict.fromkeys([other.key, column])))
            for other in self._nodes.values()
            for column, target in other.references.items()
            if target == node.name
        ]
        selects = (
            f"SELECT {column} AS {key} FROM {table} known"  # noqa: S608
            for column, table in tables
        )
        union = "\nUNION ALL\n".join(selects)
        return f"""\
(
  SELECT DISTINCT {key}
  FROM (
    {indented(union, 4)}
  ) every_key
  WHERE {key} IS NOT NULL
)"""  # noqa: S608

    def fact(self, fact: Fact) -> str:
        where = f"facts.{fact.name}"
        node = self._start(fact, where)
        joins = Joins(where, self.name, self._nodes, {node.name: str})
        key = joins.column(node.name, node.key)
        keys = [(node.key, key)]
        for name in fact.dimensions:
            start = self.dimensions[name].start
            # The foreign key itself: it has a value when the dimension is late.
            value = key if start == node.name else joins.reference(start)
            keys.append((key_column(name), value))
        filters = [f"{key} IS NOT NULL"]
        if fact.where:
            filters.append(f"({joins.sql(fact.where)})")
        return self._select(joins, fact, keys, where=filters)


@dataclass(frozen=True)
class StarOverVault(StarSql):
    """A model over ``vault``, whose tables' names begin with ``begin``."""

    vault: DataVault
    begin: str

    def _satellite(self, satellite: Satellite, columns: Iterable[str]) -> str:
        keys = [key_column(key) for key in satellite.keys]
        return self.last(
            f"{self.begin}sat_{satellite.name}",
            keys,
            dict.fromkeys([*keys, *columns]),
            "version_number DESC",
        )

    @cached_property
    def _nodes(self) -> dict[str, Node]:
        satellites = {
            name: Node(
                name,
                f"sat_{name}",
                "",
                lambda columns, satellite=satellite: self._satellite(
                    satellite, columns
                ),
                satellite.references,
                frozenset(
                    column.lower()
                    for column in (
                        *map(key_column, satellite.keys),
                        *satellite.columns,
                        *ADDED,
                    )
                ),
            )
            for name, satellite in self.vault.satellites.items()
        }
        codes = {
            name: Node(
                name,
                f"ref_{name}",
                table.key,
                lambda _, name=name: f"{self.begin}ref_{name}",
                table.references,
                frozenset(column.lower() for column in (table.key, *table.columns)),
            )
            for name, table in self.vault.reference_tables.items()
        }
        return {**satellites, **codes}

    def _start(self, table: Dimension, where: str) -> tuple[Joins, "_Keys"]:
        """The joins of ``table``, from its hub, and the business keys it reaches."""
        declaration.one_of(table.start, self.vault.hubs, f"{where}.key")
        keys = _Keys(self, table, where)
        roots = {
            name: (
                lambda satellite=satellite: keys.on(
                    f"sat_{satellite.name}", satellite.keys
                )
            )
            for name, satellite in self.vault.satellites.items()
            if set(satellite.keys) <= set(keys.links)
        }
        joins = Joins(where, self.name, self._nodes, roots)
        joins.add(f"hub_{table.start}", f"{self.begin}hub_{table.start}")
        keys.joins = joins
        return joins, keys

    def _described(self, joins: Joins, key: str) -> list[str]:
        """The key in each satellite of ``key``: null where it says nothing of it."""
        return [
            joins.column(name, key_column(key))
            for name, satellite in self.vault.satellites.items()
            if satellite.keys == (key,)
        ]

    def dimension(self, dimension: Dimension) -> str:
        where = f"dimensions.{dimension.name}"
        joins, keys = self._start(dimension, where)
        described = self._described(joins, dimension.start)
        nothing = " AND ".join(f"{column} IS NULL" for column in described)
        inferred = f"CASE WHEN {nothing} THEN TRUE ELSE FALSE END"
        return self._select(
            joins,
            dimension,
            [(key_column(dimension.name), keys.column(dimension.start))],
            [("is_inferred", inferred if described else "FALSE")],
        )

    def fact(self, fact: Fact) -> str:
        where = f"facts.{fact.name}"
        joins, keys = self._start(fact, where)
        selected = [
            (key_column(key), keys.column(key)) for key in (fact.start, *fact.keys)
        ] + [
            (key_column(name), keys.column(self.dimensions[name].start))
            for name in fact.dimensions
        ]
        # A key that another fact names, and that no source describes, is not a fact yet.
        described = [
            f"{column} IS NOT NULL" for column in self._described(joins, fact.start)
        ]
        filters = [f"({' OR '.join(described)})"] if described else []
        if fact.where:
            filters.append(f"({joins.sql(fact.where)})")
        return self._select(joins, fact, selected, where=filters)


class _Keys:
    """The business keys that a table reaches from its own, through links in order.

    A link is followed from its driving keys, which have one of the others at a time.
    """

    joins: Joins

    def __init__(self, star: StarOverVault, table: Dimension, where: str):
        self.star = star
        self.where = where
        #: Each key -> the link that gives it, or None for the table's own.
        self.links: dict[str, Link | None] = {table.start: None}
        self._joined: set[str] = set()
        for name in table.through:
            place = f"{where}.through"
            links = star.vault.links
            link = links[declaration.one_of(name, links, place)]
            if not link.driving:
                raise ValueError(
                    f"{place}: the link {name} has no driving key, so it may give "
                    "several rows for one"
                )
            if missing := [key for key in link.driving if key not in self.links]:
                raise ValueError(
                    f"{place}: the link {name} is followed from {', '.join(missing)}, "
                    "which is not reached before it"
                )
            for key in link.keys:
                self.links.setdefault(key, link)

    def column(self, key: str) -> str:
        """The column of ``key``, whose link is joined when it was not yet."""
        declaration.one_of(key, self.links, f"{self.where}, the keys that it reaches")
        link = self.links[key]
        name = self.star.name
        if link is None:
            return f"{name(f'hub_{key}')}.{name(key_column(key))}"
        alias = f"link_{link.name}"
        if link.name not in self._joined:
            on = self.on(alias, link.driving)
            self._joined.add(link.name)
            table = f"{self.star.begin}{alias}"
            self.joins.add(alias, table, f"{on} AND {name(alias)}.is_current = TRUE")
        return f"{name(alias)}.{name(key_column(key))}"

    def on(self, alias: str, keys: Iterable[str]) -> str:
        name = self.star.name
        return " AND ".join(
            f"{name(alias)}.{name(key_column(key))} = {self.column(key)}"
            for key in keys
        )
