"""The joins of one table of a dimensional model.

A join goes only from a table to one that has a single row for what it asks: from a
foreign key to the table it names. So the rows of a dimension or of a fact are never
multiplied, and never lost, since every join is a ``LEFT JOIN``.
"""

import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field

from debussy.pipeline.data_transformation.modeling import declaration
from debussy.pipeline.data_transformation.modeling.star import Expression

#: A column in a SQL expression, and what is not one: strings, comments, templates.
_COLUMN = re.compile(
    r"'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/|\{\{.*?\}\}"
    r'|(?<![\w.$"`])(?P<table>[^\W\d]\w*)\s*\.\s*'
    r'(?P<column>"[^"]+"|`[^`]+`|\w+)(?!\w)(?!\s*\()',
    re.DOTALL,
)


@dataclass(frozen=True)
class Node:
    """A table with one row for each ``key``, that the model reads columns from.

    ``read`` gives what goes after ``FROM``, with the columns that are needed. ``known``
    has the columns, in lower case, or is None when nothing says them. ``alias`` is its
    name in the query: never the one of a column, which some warehouses would confuse.
    """

    name: str
    alias: str
    key: str
    read: Callable[[Iterable[str]], str]
    references: Mapping[str, str] = field(default_factory=dict)
    known: frozenset[str] | None = None


@dataclass
class _Join:
    alias: str
    #: The text of the table, or its node, whose columns are known at the end.
    table: str | Node
    on: str
    columns: dict[str, None] = field(default_factory=dict)

    def render(self) -> str:
        text = self.table
        if isinstance(text, Node):
            text = text.read(self.columns)
        return f"{text} {self.alias}{self.on and f' ON {self.on}'}"


class Joins:
    """Collects the tables that the columns of one table need, in order.

    ``roots`` are the tables that it reaches with no reference -> how each one is joined.
    """

    def __init__(
        self,
        where: str,
        name: Callable[[str], str],
        nodes: Mapping[str, Node],
        roots: Mapping[str, Callable[[], str]],
    ):
        self.where = where
        self.name = name
        self.nodes = nodes
        self.roots = roots
        self._joins: dict[str, _Join] = {}

    def add(self, name: str, table: str | Node, on: str = "") -> None:
        alias = table.alias if isinstance(table, Node) else name
        self._joins[name] = _Join(self.name(alias), table, on)

    def column(self, table: str, column: str) -> str:
        """A column of ``table``, which is joined when it was not yet."""
        declaration.one_of(table, self.nodes, self.where)
        known = self.nodes[table].known
        if known is not None and column.lower() not in known:
            raise ValueError(f"{self.where}: {table} has no column {column}")
        self._reach(table)
        self._joins[table].columns[column] = None
        return f"{self.name(self.nodes[table].alias)}.{self.name(column)}"

    def expression(self, expression: Expression) -> str:
        if expression.sql is not None:
            return self.sql(expression.sql)
        columns = [self.column(*pair) for pair in expression.columns]
        return columns[0] if len(columns) == 1 else f"COALESCE({', '.join(columns)})"

    def sql(self, text: str) -> str:
        """The user's own SQL, with the names of its columns as this query has them."""

        def column(match: re.Match) -> str:
            if not match["table"]:
                return match[0]
            return self.column(match["table"], match["column"].strip('"`'))

        return _COLUMN.sub(column, text)

    def reference(self, table: str) -> str:
        """The foreign key that names ``table``, which is not joined."""
        ways = [
            (parent, column)
            for parent in self._reachable(without=table)
            for column, target in self.nodes[parent].references.items()
            if target == table
        ]
        if not ways:
            raise ValueError(f"{self.where}: nothing here has a reference to {table}")
        if len(ways) > 1:
            names = " and ".join(sorted(f"{p}.{column}" for p, column in ways))
            raise ValueError(
                f"{self.where}: {table} is reached in more than one way, from {names}: "
                "declare the table once for each one, with a name of its own"
            )
        return self.column(*ways[0])

    def _reachable(self, without: str) -> list[str]:
        found = [name for name in self.roots if name != without]
        for name in found:
            for target in self.nodes[name].references.values():
                if target != without and target not in found:
                    found.append(target)
        return found

    def _reach(self, table: str) -> None:
        if table in self._joins:
            return
        node = self.nodes[table]
        if table in self.roots:
            on = self.roots[table]()
        else:
            key = f"{self.name(node.alias)}.{self.name(node.key)}"
            on = f"{key} = {self.reference(table)}"
        self.add(table, node, on)
        if node.key:
            self._joins[table].columns[node.key] = None

    def render(self) -> str:
        """The ``FROM`` and its joins."""
        first, *others = (join.render() for join in self._joins.values())
        return "\n".join([f"FROM {first}", *(f"LEFT JOIN {join}" for join in others)])
