"""What Ingres says of its tables and of the columns of a query.

See https://docs.actian.com/vector/6.2/SQLLang/Standard_Catalogs_for_All_Databases.htm.
"""

import datetime as dt
import decimal
import logging

from debussy.core.contracts.types import NativeColumn
from debussy.provider.database import table_columns_of
from debussy.routing.query import table_parts

log = logging.getLogger(__name__)

#: The types ODBC gives, as Python classes -> Actian type. JDBC gives Actian's names.
_PYTHON_TYPES = {
    str: "varchar",
    bytes: "varbyte",
    bytearray: "varbyte",
    bool: "boolean",
    float: "float8",
    decimal.Decimal: "decimal",
    dt.date: "ansidate",
    dt.time: "time",
    dt.datetime: "timestamp",
}
#: The digits an integer has at most -> Actian type.
_INTEGERS = ((5, "smallint"), (10, "integer4"))
_WITH_LENGTH = ("char", "byte", "binary", "text")


def quote(connection, name: str) -> str:
    """``name`` as a delimited identifier."""
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


def _rows(connection, sql: str) -> list[tuple]:
    cursor = connection.cursor()
    try:
        cursor.execute(sql)
        return [
            tuple(v.strip() if isinstance(v, str) else v for v in row)
            for row in cursor.fetchall()
        ]
    finally:
        cursor.close()


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def tables(connection, schema: str | None = None) -> list[str]:
    """The tables of ``schema``, else of the user and of the database's owner."""
    owner = (
        f"table_owner = {_literal(schema)}"
        if schema
        else "(table_owner = USER OR table_owner = DBMSINFO('dba'))"
    )
    rows = _rows(
        connection,
        "SELECT table_name FROM iitables "
        f"WHERE table_type = 'T' AND system_use = 'U' AND {owner}",
    )
    return sorted({str(row[0]) for row in rows})


def describe(connection, query: str) -> list[NativeColumn]:
    """The columns of ``query``, which reads no rows, on a DB-API ``connection``.

    The driver gives the types of the result. A column straight from the only table of the
    query has the type and the comment in the catalog, which tell an ``INGRESDATE`` from a
    timestamp.
    """
    cursor = connection.cursor()
    try:
        cursor.execute(f"SELECT * FROM ({query}\n) AS q WHERE 1 = 0")
        described = [_from_driver(*column[:7]) for column in cursor.description]
    finally:
        cursor.close()
    table, straight = table_columns_of(query)
    catalog = _catalog(connection, table) if table else {}
    columns = []
    for column in described:
        name = column.name.lower()
        if name in catalog and (straight is None or name in straight):
            column = _from_catalog(column, *catalog[name])
        columns.append(column)
    return columns


def _from_driver(
    name, kind, _display, size, precision, scale, nullable
) -> NativeColumn:
    if kind is int:
        kind = next((n for most, n in _INTEGERS if (precision or 99) <= most), "bigint")
    kind = _PYTHON_TYPES.get(kind, kind)
    kind = str(kind).lower()
    has_length = any(word in kind for word in _WITH_LENGTH) and "long" not in kind
    return NativeColumn(
        name=str(name),
        type=kind,
        length=size if has_length else None,
        precision=precision if kind == "decimal" else None,
        scale=scale if kind == "decimal" else None,
        # Zero is also what a driver says when it does not know: take microseconds.
        seconds=scale or None,
        # 0 or False; JDBC has 2 for unknown.
        nullable=bool(nullable),
    )


def _from_catalog(
    column: NativeColumn, kind, length, scale, nulls, comment
) -> NativeColumn:
    kind = kind.lower()
    is_decimal = kind == "decimal"
    return NativeColumn(
        name=column.name,
        type=kind,
        length=None if is_decimal else length,
        precision=length if is_decimal else None,
        scale=scale if is_decimal else None,
        seconds=column.seconds,
        nullable=nulls != "N",
        comment=comment,
    )


def _table_filter(table: list[str]) -> str:
    *owner, name = table
    where = f"LOWER(table_name) = {_literal(name.lower())}"
    if owner:
        where += f" AND LOWER(table_owner) = {_literal(owner[-1].lower())}"
    return where


def table_comment(connection, table: str) -> str | None:
    """The long or short comment, only if the table has one possible owner."""
    where = _table_filter(table_parts(table))
    rows = _rows(
        connection,
        "SELECT short_remark, long_remark FROM iitables LEFT JOIN iidb_comments "
        "ON object_name = table_name AND object_owner = table_owner "
        f"WHERE {where}",
    )
    if len(rows) != 1:
        return None
    short, long = rows[0]
    return long or short or None


def _catalog(connection, table: list[str]) -> dict[str, tuple]:
    """The columns of ``table`` by name; none when two users have a table of its name."""
    where = _table_filter(table)
    rows = _rows(
        connection,
        "SELECT table_owner, column_name, column_datatype, column_length, column_scale, "
        f"column_nulls FROM iicolumns WHERE {where}",
    )
    if len({row[0] for row in rows}) != 1:
        return {}
    comments = _comments(connection, table[-1], rows[0][0])
    return {
        str(column).lower(): (
            str(kind),
            length,
            scale,
            str(nulls),
            comments.get(column),
        )
        for _, column, kind, length, scale, nulls in rows
    }


def _comments(connection, table: str, owner: str) -> dict[str, str]:
    try:
        rows = _rows(
            connection,
            "SELECT subobject_name, short_remark, long_remark FROM iidb_subcomments "
            f"WHERE LOWER(object_name) = {_literal(table.lower())} "
            f"AND object_owner = {_literal(owner)}",
        )
    except Exception as error:  # an older server, or no right to read it
        log.info("No column comments: %s", type(error).__name__)
        return {}
    return {name: str(long or short) for name, short, long in rows if long or short}
