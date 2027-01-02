"""What the text of an extraction query says: the table it reads, the columns it names.

It splits the SQL in names and symbols, and does not parse it: a query it cannot tell has
no table.
"""

import re

#: A comment, a text, a quoted name (in any database's quotes), a name, a symbol.
_TOKEN = re.compile(
    r"(?P<comment>--[^\n]*|/\*.*?\*/)|(?P<text>'(?:[^']|'')*')"
    r'|(?P<quoted>"(?:[^"]|"")+"|`(?:[^`]|``)+`|\[(?:[^\]]|\]\])+\])'
    r"|(?P<word>[\w$]+)|(?P<symbol>\S)",
    re.DOTALL,
)
#: ``-- left out: a, b`` or ``/* left out: a, b */``.
_LEFT_OUT = re.compile(
    r"(?:--|/\*)\s*left\s+out\s*:(.*?)(?:\*/)?", re.DOTALL | re.IGNORECASE
)
#: What reads more than the rows of one table, or groups them.
_NOT_ONE_TABLE = {
    "APPLY",
    "EXCEPT",
    "GROUP",
    "INTERSECT",
    "JOIN",
    "MINUS",
    "STRAIGHT_JOIN",
    "UNION",
}
#: What ends the list of tables of a query.
_AFTER_TABLES = {"FETCH", "FOR", "LIMIT", "OFFSET", "ORDER", "WHERE"}


#: What changes data, or runs what may change it.
_CHANGES = {
    *("ALTER", "CALL", "CREATE", "DELETE", "DROP", "EXEC", "EXECUTE"),
    *("INSERT", "INTO", "MERGE", "TRUNCATE", "UPDATE"),
}


def is_select(sql: str) -> bool:
    """Whether ``sql`` is one query that only reads.

    It is for the mistakes of a person: who wants to change data has other ways.
    """
    tokens = [match for match in _TOKEN.finditer(sql) if match.lastgroup != "comment"]
    words = [
        token.group().upper()
        for token in tokens
        if token.lastgroup in ("word", "symbol")
    ]
    first = next((word for word in words if word != "("), "")
    return (
        first in ("SELECT", "WITH") and ";" not in words and not _CHANGES & set(words)
    )


def table_parts(table: str) -> list[str]:
    """The unquoted parts of a table name, keeping dots inside identifiers."""
    names = []
    for token in _TOKEN.finditer(table):
        part = token.group()
        if token.lastgroup == "quoted":
            names.append(part[1:-1].replace(part[-1] * 2, part[-1]))
        elif token.lastgroup == "word":
            names.append(part)
    return names


def split_name(table: str) -> tuple[str | None, str]:
    """The schema, if any, and the name of a table, as a query has it."""
    parts = table_parts(table)
    return (parts[-2] if len(parts) > 1 else None, parts[-1])


class Query:
    """An extraction query, as its text has it."""

    def __init__(self, sql: str, *, supports_from_only: bool = True):
        tokens = [(match.lastgroup, match[0]) for match in _TOKEN.finditer(sql)]
        comments = [text for kind, text in tokens if kind == "comment"]
        #: The names in its ``left out: a, b`` comments, in lower case.
        self.left_out = {
            name.strip().strip('"`[]').lower()
            for comment in comments
            if (match := _LEFT_OUT.fullmatch(comment))
            for name in match[1].split(",")
            if name.strip()
        }
        self._tokens = [token for token in tokens if token[0] != "comment"]
        #: The only table it reads, as written there, or ``None``.
        self.table: str | None = None
        #: The words of the table's name.
        self._table_at = range(0)
        self._find_table(supports_from_only)

    @property
    def single_table(self) -> str | None:
        """The table to take a comment from, excluding even nested queries."""
        if sum(text.upper() == "SELECT" for _, text in self._tokens) != 1:
            return None
        return self.table

    def _find_table(self, supports_from_only: bool) -> None:
        depth = 0
        at_top = []
        for at, (kind, text) in enumerate(self._tokens):
            depth -= text == ")"
            if depth == 0 and kind != "quoted":
                at_top.append((at, text.upper()))
            depth += text == "("
        words = [text for _, text in at_top]
        if (
            words[:1] != ["SELECT"]
            or words.count("FROM") != 1
            or _NOT_ONE_TABLE.intersection(words)
        ):
            return
        first = start = at_top[words.index("FROM")][0] + 1
        # In FROM ONLY schema.table the modifier is neither a table nor a column.
        # Quoted names retain their delimiters, so "only" remains an identifier.
        if (
            supports_from_only
            and self._text(start).upper() == "ONLY"
            and self._is_name(start + 1)
            and self._text(start + 1).upper() not in _AFTER_TABLES | {"AS"}
        ):
            start += 1
        end = self._name_end(start)
        for at, text in at_top:
            if at >= end and text in _AFTER_TABLES:
                break
            if at >= end and text in (",", "("):
                return
        if end > start:
            self._table_at = range(first, end)
            self.table = "".join(self._tokens[at][1] for at in range(start, end))

    def _name_end(self, start: int) -> int:
        """Where the name at ``start``, with its schema, ends."""
        end = start
        while self._is_name(end):
            end += 1
            if self._text(end) != "." or not self._is_name(end + 1):
                break
            end += 1
        return end

    def _text(self, at: int) -> str:
        return self._tokens[at][1] if 0 <= at < len(self._tokens) else ""

    def _is_name(self, at: int) -> bool:
        return at < len(self._tokens) and self._tokens[at][0] in ("quoted", "word")

    def names(self) -> set[str]:
        """The names that can be a column's, in lower case.

        They are not the table, a function, nor what follows an ``AS``: an alias, or the
        type of a ``CAST``.
        """
        return {
            text.strip('"`[]').lower()
            for at, (_, text) in enumerate(self._tokens)
            if self._is_name(at)
            and at not in self._table_at
            and self._text(at + 1) != "("
            and self._text(at - 1).upper() != "AS"
        }
