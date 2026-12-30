"""Relational databases: sources of the ingestion and destinations of the reverse ETL.

Each package declares its database in ``RDBMS``. The docstring of
``debussy.routing.rdbms`` says what an entry has. A database that belongs to a data
platform, such as Ingres, is in the platform's package.

What several of them share is here.
"""

import re

from debussy.core.contracts import types
from debussy.routing.query import table_parts


def scalar_type(column: dict, database: str) -> types.ColumnType:
    """The type of an ISO ``column``, for a ``database`` with no nested columns."""
    kind = types.parse(column["type"])
    repeated = (column.get("mode") or "").upper() == types.REPEATED
    if kind.name == types.ROW or kind.array or repeated:
        raise types.unsupported(column, f"{database} has no nested or repeated columns")
    return kind


def split_key(table, columns: list[str]) -> tuple[list[str], list[str]]:
    """The primary key of the SQLAlchemy ``table``, and the ``columns`` not in it."""
    keys = [column.name for column in table.primary_key.columns]
    return keys, [column for column in columns if column not in keys]


def update_on_conflict(insert, table, columns: list[str], source=None):
    """``INSERT ... ON CONFLICT (<key>) DO UPDATE``, with a dialect's ``insert``."""
    from sqlalchemy import select, true

    keys, updated = split_key(table, columns)
    statement = insert(table)
    if source is not None:
        # SQLite reads ``SELECT ... FROM s ON CONFLICT`` as a join without a
        # WHERE: its documentation asks for one.
        rows = select(*(source.c[column] for column in columns)).where(true())
        statement = statement.from_select(columns, rows)
    if not updated:
        return statement.on_conflict_do_nothing(index_elements=keys)
    return statement.on_conflict_do_update(
        index_elements=keys, set_={c: statement.excluded[c] for c in updated}
    )


#: A name in a query, quoted or not.
_NAME = r'(?:"[^"]+"|\w+)'
#: A query of one table, with nothing that adds nulls to its columns.
_ONE_TABLE = re.compile(
    rf"\s*SELECT\s+(?P<columns>.+?)\s+FROM\s+(?P<table>{_NAME}(?:\.{_NAME})*)"
    rf"(?:\s+(?:AS\s+)?(?!WHERE\b|ORDER\b|LIMIT\b){_NAME})?"
    r"(?:\s+(?:WHERE|ORDER|LIMIT)\b.*)?\s*",
    re.IGNORECASE | re.DOTALL,
)
#: What gives a null to a column that has none in its table.
_ADDS_NULLS = re.compile(r"\b(JOIN|ROLLUP|CUBE|GROUPING)\b", re.IGNORECASE)


def _without_texts(query: str) -> str:
    return re.sub(r"'(?:[^']|'')*'", "''", query)


def adds_nulls(query: str) -> bool:
    """Whether a column of ``query`` can be null when the one of its table cannot."""
    return bool(_ADDS_NULLS.search(_without_texts(query)))


def table_columns_of(query: str) -> tuple[list[str], set[str] | None]:
    """The table of a ``query`` that reads one, and the columns straight from it.

    It is for the databases that do not say where the columns of a result come from. The
    table is the parts of its name, and the columns ``None`` for all of them. There is no
    table when the query is not simple enough to tell.
    """
    plain = _without_texts(query)
    if len(re.findall(r"\bFROM\b", plain, re.IGNORECASE)) != 1 or re.search(
        r"\b(UNION|EXCEPT|INTERSECT)\b", plain, re.IGNORECASE
    ):
        return [], set()
    match = _ONE_TABLE.fullmatch(plain)
    if match is None:
        return [], set()
    table = [part.strip('"') for part in re.findall(_NAME, match["table"])]
    selected = match["columns"]
    if selected.strip() == "*":
        return table, None
    while "(" in selected and (shorter := re.sub(r"\([^()]*\)", "", selected)):
        if shorter == selected:
            break
        selected = shorter
    straight = set()
    for item in selected.split(","):
        found = re.fullmatch(rf"(?:{_NAME}\.)?({_NAME})", item.strip())
        if found:
            straight.add(found[1].strip('"').lower())
    return table, straight


def tables(connection, schema: str | None = None) -> list[str]:
    """The tables of ``schema``, else of the default one.

    ``connection`` is SQLAlchemy's.
    """
    from sqlalchemy import inspect

    return sorted(inspect(connection).get_table_names(schema=schema))


def quote(connection, name: str) -> str:
    """``name`` as an identifier of the SQLAlchemy ``connection``, quoted if needed."""
    return connection.dialect.identifier_preparer.quote(name)


def table_comment(connection, table: str) -> str | None:
    """The table comment from SQLAlchemy, with each identifier unquoted."""
    from sqlalchemy import inspect

    *schema, name = table_parts(table)
    comment = inspect(connection).get_table_comment(
        name, schema=".".join(schema) or None
    )
    return comment["text"] or None
