"""What fits where the cursor is, in YAML and in SQL, without Qt."""

import re
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field

from debussy.core.config.loading import top_level_value
from debussy.core.config.shape import COMPOSITION_TYPE_KEY
from debussy.pipeline.yaml_keys import Key, key_at, pipeline_keys


@dataclass(frozen=True)
class Suggestion:
    """A word that fits, and what it means."""

    text: str
    about: str = ""
    #: What goes in the text, when it is not only the word.
    insert: str = ""

    @property
    def inserted(self) -> str:
        return self.insert or self.text


@dataclass(frozen=True)
class Suggestions:
    """The words that fit, in place of the text from ``start`` to the cursor."""

    start: int
    words: list[Suggestion]


#: The text and the place of the cursor in it -> what fits there.
Suggest = Callable[[str, int], Suggestions | None]

#: The letters to write before a word that only has them inside shows.
_LEAST_INSIDE = 3

# -- YAML ----------------------------------------------------------------------
_LINE = re.compile(r"(?P<before>\s*(?:- +)*)(?P<key>[\w.-]+)\s*:(?P<value>.*)")
_WRITING = re.compile(r"(?P<before>\s*(?:- +)*)(?P<word>[\w.-]*)")
_VALUE = re.compile(r"\s*(?:- +)*(?P<key>[\w.-]+)\s*:\s+(?P<word>[\"'@\w.-]*)")
#: The last key before a brace, the keys of a mapping in the line, and what is written.
_IN_BRACES = re.compile(r"(?P<key>[\w.-]+)\s*:\s*(?:\[\s*)?\{(?P<inside>[^{}]*)$")
_LAST = re.compile(r"(?:^|,)\s*(?P<word>[\w.-]*)$")


@dataclass(frozen=True)
class _Line:
    """A line with a key, and the column where the key begins."""

    column: int
    key: str
    value: str
    #: Whether it begins an item of a list.
    is_first: bool


def _key_lines(lines: Sequence[str]) -> Iterator[_Line | None]:
    """The lines with a key. ``None`` is a line with something else."""
    for line in lines:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        found = _LINE.match(line)
        yield (
            _Line(
                len(found["before"]),
                found["key"],
                found["value"].strip(),
                "-" in found["before"],
            )
            if found
            else None
        )


def _parents(before: Sequence[str], column: int) -> list[str] | None:
    """The keys over a key at ``column``, or ``None`` in the lines of a long text."""
    path: list[str] = []
    for line in _key_lines(before[::-1]):
        if line is None or line.column >= column:
            continue
        if line.value[:1] in ("|", ">"):
            return None
        path.insert(0, line.key)
        column = line.column
    return path


def _siblings(
    before: Sequence[str], after: Sequence[str], column: int, is_first: bool
) -> set[str]:
    """The keys that the same mapping has already.

    Each item of a list has its own: ``is_first`` says that the cursor begins one.
    """
    found = set()
    for line in _key_lines([] if is_first else before[::-1]):
        if line is not None and line.column < column:
            break
        if line is not None and line.column == column:
            found.add(line.key)
            if line.is_first:
                break
    for line in _key_lines(after):
        if line is None or line.column > column:
            continue
        if line.column < column or line.is_first:
            break
        found.add(line.key)
    return found


def yaml_suggestions(
    text: str, position: int, connections: Sequence[str] = ()
) -> Suggestions | None:
    """The keys, or the values, that fit at ``position`` in a pipeline."""
    lines = text.split("\n")
    before = text[:position].split("\n")
    line = before.pop()
    after = lines[len(before) + 1 :]
    if "#" in line:
        return None
    root = pipeline_keys(top_level_value(text, COMPOSITION_TYPE_KEY))
    if braces := _IN_BRACES.search(line):
        return _inside_braces(line, braces, before, root, position)
    if value := _VALUE.fullmatch(line):
        found = _LINE.match(line)
        path = _parents(before, len(found["before"])) if found else None
        if path is None:
            return None
        return _values(
            key_at([*path, value["key"]], root), value, position, connections
        )
    writing = _WRITING.fullmatch(line)
    if writing is None:
        return None
    column = len(writing["before"])
    path = _parents(before, column)
    known = None if path is None else key_at(path, root)
    taken = _siblings(before, after, column, "-" in writing["before"])
    return _keys(known, taken, position - len(writing["word"]))


def _keys(known: Key | None, taken: set[str], start: int) -> Suggestions | None:
    if known is None or known.keys is None or known.by_name:
        return None
    words = [
        Suggestion(name, key.about, f"{name}: ")
        for name, key in known.keys.items()
        if name not in taken
    ]
    return Suggestions(start, words)


def _inside_braces(
    line: str, braces: re.Match, before: Sequence[str], root: Key, position: int
) -> Suggestions | None:
    """The keys of a mapping in one line, such as ``source: {type: mysql, |}``."""
    word = _LAST.search(braces["inside"])
    first = re.match(r"\s*(?:- +)*", line)
    path = _parents(before, first.end() if first else 0)
    if word is None or path is None:
        return None
    head = _LINE.match(line)
    if head and head["key"] != braces["key"]:
        path.append(head["key"])
    taken = set(re.findall(r"([\w.-]+)\s*:", braces["inside"]))
    known = key_at([*path, braces["key"]], root)
    return _keys(known, taken, position - len(word["word"]))


def _values(
    known: Key | None, value: re.Match, position: int, connections: Sequence[str]
) -> Suggestions | None:
    words = list(known.values) if known else []
    if value["key"] == "connection" or value["key"] == "destination_connection_id":
        words = list(connections)
    if not words:
        return None
    return Suggestions(
        position - len(value["word"]), [Suggestion(word) for word in words]
    )


# -- SQL -----------------------------------------------------------------------
_KEYWORDS = (
    *("SELECT", "FROM", "WHERE", "GROUP BY", "ORDER BY", "HAVING", "LIMIT"),
    *("JOIN", "LEFT JOIN", "INNER JOIN", "FULL JOIN", "CROSS JOIN", "ON", "AS"),
    *("AND", "OR", "NOT", "IN", "IS NULL", "IS NOT NULL", "BETWEEN", "LIKE"),
    *("CASE", "WHEN", "THEN", "ELSE", "END", "DISTINCT", "UNION ALL", "WITH"),
    *("COUNT(*)", "SUM(", "AVG(", "MIN(", "MAX(", "COALESCE(", "CAST(", "OVER ("),
    *("PARTITION BY", "ROW_NUMBER()", "CURRENT_DATE", "DESC", "ASC"),
)
_NAME = r"(?:[\w$]+|\"[^\"]+\"|`[^`]+`|\[[^\]]+\])"
_TABLE = rf"{_NAME}(?:\.{_NAME})*"
_USED = re.compile(
    rf"\b(?:FROM|JOIN)\s+(?P<table>{_TABLE})(?:\s+(?:AS\s+)?(?P<alias>\w+))?",
    re.IGNORECASE,
)
_WORD = re.compile(r"(?:(?P<of>\w+)\.)?(?P<word>\w*)$")
_AFTER_FROM = re.compile(
    rf"\b(?:FROM|JOIN)\s+(?P<word>(?:{_NAME}\.?)*)$", re.IGNORECASE
)
_NOT_AN_ALIAS = frozenset(
    (
        *("where", "group", "order", "having", "limit", "join", "left", "right"),
        *("inner", "full", "cross", "on", "union", "window", "using"),
    )
)


@dataclass
class SqlNames:
    """The tables of a database, and the columns that are known."""

    #: The name that a query gives to a table -> its name alone.
    tables: dict[str, str] = field(default_factory=dict)
    #: The name in a query -> the name and the type of each column.
    columns: dict[str, list[tuple[str, str]]] = field(default_factory=dict)

    def used(self, text: str) -> dict[str, str]:
        """The tables that the query ``text`` reads: each alias -> the name."""
        by_name = {sql.lower(): sql for sql in self.tables}
        by_name |= {name.lower(): sql for sql, name in self.tables.items()}
        found = {}
        for match in _USED.finditer(text):
            table = by_name.get(match["table"].lower())
            if table is None:
                continue
            alias = match["alias"]
            if not alias or alias.lower() in _NOT_AN_ALIAS:
                alias = self.tables[table]
            found[alias.lower()] = table
        return found

    def unknown(self, text: str) -> list[str]:
        """The tables that the query reads, whose columns are still to be read."""
        return [
            t for t in dict.fromkeys(self.used(text).values()) if t not in self.columns
        ]

    def suggestions(self, text: str, position: int) -> Suggestions | None:
        """What fits at ``position`` in the query ``text``."""
        before = text[:position]
        if _in_a_text(before):
            return None
        if after := _AFTER_FROM.search(before):
            word = after["word"]
            words = [
                Suggestion(name, sql if sql != name else "", sql)
                for sql, name in self.tables.items()
            ]
            return Suggestions(position - len(word), words)
        found = _WORD.search(before)
        if found is None:  # pragma: no cover - it finds the empty word too
            return None
        start = position - len(found["word"])
        used = self.used(text)
        if found["of"]:
            table = used.get(found["of"].lower())
            return Suggestions(start, self._columns([table] if table else []))
        words = self._columns(dict.fromkeys(used.values()))
        words += [Suggestion(keyword) for keyword in _KEYWORDS]
        return Suggestions(start, words)

    def _columns(self, tables) -> list[Suggestion]:
        return [
            Suggestion(name, f"{self.tables.get(table, table)} · {kind}")
            for table in tables
            for name, kind in self.columns.get(table, ())
        ]


def _in_a_text(before: str) -> bool:
    """Whether the cursor is in a text or in a comment."""
    line = before.rpartition("\n")[2]
    return before.count("'") % 2 == 1 or "--" in line


def matching(words: Sequence[Suggestion], written: str) -> list[Suggestion]:
    """The ``words`` that begin with what is ``written``, and then the ones with it."""
    wanted = written.lower()
    first = [
        word
        for word in words
        if word.text.lower().startswith(wanted)
        or word.inserted.lower().startswith(wanted)
    ]
    if len(wanted) < _LEAST_INSIDE:
        return first
    return first + [w for w in words if w not in first and wanted in w.text.lower()]
