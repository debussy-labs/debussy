"""The comments of a table and its columns on Actian, from their descriptions."""

import logging

from debussy.core.contracts.actions import warehouse as actions
from debussy.provider.platform.actian.data_platform import sql as db
from debussy.provider.platform.actian.data_platform.sql import quote, table_name

log = logging.getLogger(__name__)

#: Actian's limit on the text of a table or column comment, in bytes of UTF-8. Its
#: documentation says characters, but it refuses 1600 with accents.
COMMENT_BYTES = 1600


def save(connection_id, schema, table, columns, description):
    """Set the comments that changed, each in a transaction of its own.

    It runs after the schema changes, as a comment may need more grants than the table.
    One that fails loses neither the others nor the schema changes.
    """
    wanted = {
        name: _fit(text)
        for name, text in actions.descriptions(description, columns).items()
    }
    if not wanted:
        return
    failed = []
    try:
        connection = db.open_connection(connection_id)
        try:
            current = _current(connection, schema, table)
            for name, text in wanted.items():
                if current.get(name) == text.rstrip():
                    continue
                target = "TABLE " if name is None else "COLUMN "
                target += table_name(schema, table)
                if name is not None:
                    target += f".{quote(name)}"
                if not _set(connection, target, text):
                    failed.append("the table" if name is None else f"column {name}")
        finally:
            connection.close()
    except Exception:
        # The driver error can contain the text and the physical schema is a user.
        log.warning("Could not set the table and column comments on Actian")
        return
    if failed:
        log.warning("Could not set the comment on Actian of %s", ", ".join(failed))


def _fit(text: str) -> str:
    """``text`` cut to the bytes a comment holds, without splitting a character."""
    data = text.encode()
    if len(data) <= COMMENT_BYTES:
        return text
    log.warning("Truncating a table or column description to %d bytes", COMMENT_BYTES)
    return data[:COMMENT_BYTES].decode(errors="ignore")


def _current(connection, schema, table) -> dict[str | None, str]:
    """The comments in the catalog; none, to set them all, when it cannot be read."""
    try:
        cursor = connection.cursor()
        try:
            comments = read(cursor, schema, table)
        finally:
            cursor.close()
        connection.commit()
    except Exception as error:
        log.info("Cannot read the comments on Actian: %s", type(error).__name__)
        connection.rollback()
        return {}
    return comments


def _set(connection, target, text) -> bool:
    """Set and commit one comment. Returns whether it did."""
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(f"COMMENT ON {target} IS {db.literal(text)}")
        finally:
            cursor.close()
        connection.commit()
    except Exception:
        connection.rollback()
        return False
    return True


def read(cursor, schema: str, table: str) -> dict[str | None, str]:
    """The comments of a table by column name, with ``None`` for the table's own."""
    where = "WHERE LOWER(object_owner) = ? AND LOWER(object_name) = ?"
    names = (schema.lower(), table.lower())
    of_table = "SELECT short_remark, long_remark FROM iidb_comments "
    of_columns = (
        "SELECT subobject_name, short_remark, long_remark FROM iidb_subcomments "
    )
    rows = [(None, *row) for row in db.fetch(cursor, of_table + where, names)]
    rows += db.fetch(cursor, of_columns + where, names)
    return {
        name and str(name).rstrip(): str(long or short or "").rstrip()
        for name, short, long in rows
    }
