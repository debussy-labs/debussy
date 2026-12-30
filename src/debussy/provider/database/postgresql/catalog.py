"""What PostgreSQL says of the columns of a query."""

from debussy.core.contracts.types import NativeColumn
from debussy.provider.database import adds_nulls

#: The name of a type, without its parameters. The values of an enum are text.
_TYPE = """
SELECT CASE WHEN t.typtype = 'e' THEN 'text'
  WHEN e.typtype = 'e' THEN 'text[]'
  ELSE format_type(t.oid, NULL) END
FROM pg_type t LEFT JOIN pg_type e ON e.oid = t.typelem AND t.typlen = -1
WHERE t.oid = :type
"""
_COLUMN = """
SELECT attnotnull, col_description(attrelid, attnum)
FROM pg_attribute WHERE attrelid = :table AND attnum = :column
"""
#: The size of the header a type's modifier counts.
_HEADER = 4


def describe(connection, query: str) -> list[NativeColumn]:
    """The columns of ``query``, which reads no rows, on a SQLAlchemy ``connection``."""
    from sqlalchemy import text

    cursor = connection.execute(text(f"SELECT * FROM ({query}\n) AS q LIMIT 0")).cursor
    result = getattr(cursor, "pgresult", None)
    if not hasattr(result, "ftablecol"):
        raise ValueError(
            "The columns of a PostgreSQL query are read with psycopg 3 only"
        )
    fields = [
        (
            result.fname(at).decode(),
            result.ftype(at),
            result.fmod(at),
            result.ftable(at),
            result.ftablecol(at),
        )
        for at in range(result.nfields)
    ]
    may_be_null = adds_nulls(query)
    columns = []
    for name, oid, modifier, table, number in fields:
        kind = connection.execute(text(_TYPE), {"type": oid}).scalar()
        found = None
        if table:
            found = connection.execute(
                text(_COLUMN), {"table": table, "column": number}
            ).fetchone()
        not_null, comment = found or (False, None)
        columns.append(
            NativeColumn(
                name=name,
                type=kind or f"type {oid}",
                nullable=may_be_null or not not_null,
                comment=comment,
                **_parameters(kind or "", modifier),
            )
        )
    return columns


def _parameters(kind: str, modifier: int) -> dict[str, int]:
    """The parameters of a type, from the modifier PostgreSQL packs them in."""
    kind = kind.removesuffix("[]")
    if modifier < 0:
        return {}
    if kind.startswith("character"):
        return {"length": modifier - _HEADER}
    if kind.startswith("bit"):
        return {"length": modifier}
    if kind == "numeric":
        scale = (modifier - _HEADER) & 0x7FF
        return {
            "precision": (modifier - _HEADER) >> 16,
            # Eleven bits with a sign.
            "scale": scale - 0x800 if scale & 0x400 else scale,
        }
    if kind.startswith("time"):
        return {"seconds": modifier}
    return {}


def table_comment(connection, table: str) -> str | None:
    """Let PostgreSQL resolve case, quoting and the schema search path."""
    from sqlalchemy import text

    sql = text("SELECT obj_description(to_regclass(:table), 'pg_class')")
    return connection.execute(sql, {"table": table}).scalar()
