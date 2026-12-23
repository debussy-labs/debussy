"""Relational databases: sources of the ingestion and destinations of the reverse ETL.

Each package declares its database in ``DATABASES``. The docstring of
``debussy.routing.database`` says what an entry has. A database that belongs to a data
platform, such as Ingres, is in the platform's package.

What several of them share is here.
"""

from debussy.core.contracts import types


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
