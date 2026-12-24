"""The column types of a table definition: ISO SQL, parsed and validated.

The types are the predefined ones of ISO/IEC 9075-2 (``docs/contract.md``,
"Column types"). ``parse`` reads one, whatever its spelling (``DEC(10,2)``,
``character varying(20)``), and ``str`` of the result is its canonical spelling
(``DECIMAL(10, 2)``, ``VARCHAR(20)``), which the warehouse and engine actions take. Each
warehouse and each engine maps ``ColumnType`` to its own types and refuses the ones it
cannot hold.

A table definition names its ``type_system``: ``iso``, or one a provider
declares in ``TYPE_SYSTEMS``, a map from its names to ISO types. Without one, it
has the provider-declared ``DEFAULT_TYPE_SYSTEM``, with a deprecation warning,
until Debussy 3.0. A provider's ``EXTENSION_TYPES`` are types of its own that ISO does
not have, valid in every type system.
"""

import logging
import re
from dataclasses import dataclass, replace
from importlib import import_module

from debussy.core.deprecation import deprecated

log = logging.getLogger(__name__)

ISO = "iso"
#: The type of a column with ``fields``.
ROW = "ROW"
#: The mode of an array column.
REPEATED = "REPEATED"
#: Digits of the fractional seconds: the default, and the most.
MICROSECONDS = 6
NANOSECONDS = 9
#: The types with fractional seconds.
TIMES = ("TIME", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE")
#: Precision and scale of ``DECIMAL`` and ``NUMERIC`` without them.
DEFAULT_DECIMAL = (38, 9)
#: Binary digits a ``REAL`` holds: ``FLOAT(p)`` over it is a ``DOUBLE PRECISION``.
REAL_DIGITS = 24
DOUBLE_DIGITS = 53


@dataclass(frozen=True)
class ColumnType:
    """An ISO SQL type. ``str`` gives its canonical spelling.

    ``name`` is ``CHAR``, ``VARCHAR``, ``BINARY``, ``VARBINARY``, ``SMALLINT``,
    ``INTEGER``, ``BIGINT``, ``DECIMAL``, ``REAL``, ``DOUBLE PRECISION``, ``BOOLEAN``,
    ``DATE``, ``TIME``, ``TIMESTAMP``, ``TIMESTAMP WITH TIME ZONE``, ``INTERVAL``,
    ``JSON``, ``ROW`` or a provider's extension type.
    """

    name: str
    #: Of the character and binary types; ``None`` is unbounded.
    length: int | None = None
    #: Digits of a ``DECIMAL``, or of the fractional seconds of a time.
    precision: int | None = None
    scale: int | None = None
    #: The fields of an ``INTERVAL`` (``YEAR TO MONTH``); ``None`` is every field.
    qualifier: str | None = None
    #: The fields of a ``ROW(name type, ...)``.
    fields: tuple[tuple[str, "ColumnType"], ...] = ()
    #: Whether it is an array of the type.
    array: bool = False

    def __str__(self) -> str:
        if self.length is not None:
            text = f"{self.name}({self.length})"
        elif self.name == "DECIMAL":
            text = f"DECIMAL({self.precision}, {self.scale})"
        elif self.precision not in (None, MICROSECONDS):
            word, _, zone = self.name.partition(" ")
            text = f"{word}({self.precision}) {zone}".rstrip()
        elif self.qualifier:
            text = f"{self.name} {self.qualifier}"
        elif self.fields:
            members = ", ".join(f"{_quoted(name)} {kind}" for name, kind in self.fields)
            text = f"{self.name}({members})"
        else:
            text = self.name
        return f"{text} ARRAY" if self.array else text


@dataclass(frozen=True)
class NativeColumn:
    """A column as a database's catalog describes it, for its ``iso_type``.

    What the catalog does not give is ``None``.
    """

    name: str
    #: The name of its type in the database, without the parameters.
    type: str
    #: Of the character and binary types, in characters or bytes. Below 1 is unbounded.
    length: int | None = None
    #: Digits of a number, and how many are after the decimal point.
    precision: int | None = None
    scale: int | None = None
    #: Digits of the fractional seconds.
    seconds: int | None = None
    #: Whether it can be null, as far as the database says.
    nullable: bool = True
    #: The comment the database has for it.
    comment: str | None = None


def _quoted(name: str) -> str:
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


#: The spellings of each type, longest first, and the type they start.
_SPELLINGS = {
    ("CHARACTER", "LARGE", "OBJECT"): "CLOB",
    ("BINARY", "LARGE", "OBJECT"): "BLOB",
    ("CHAR", "LARGE", "OBJECT"): "CLOB",
    ("CHARACTER", "VARYING"): "VARCHAR",
    ("CHAR", "VARYING"): "VARCHAR",
    ("BINARY", "VARYING"): "VARBINARY",
    ("DOUBLE", "PRECISION"): "DOUBLE PRECISION",
    ("CHARACTER",): "CHAR",
    ("INT",): "INTEGER",
    ("NUMERIC",): "DECIMAL",
    ("DEC",): "DECIMAL",
    **{
        (name,): name
        for name in (
            "CHAR",
            "VARCHAR",
            "CLOB",
            "BINARY",
            "VARBINARY",
            "BLOB",
            "SMALLINT",
            "INTEGER",
            "BIGINT",
            "DECIMAL",
            "REAL",
            "FLOAT",
            "BOOLEAN",
            "DATE",
            "TIME",
            "TIMESTAMP",
            "INTERVAL",
            "JSON",
            "ROW",
        )
    },
}
_INTERVAL_FIELDS = ("YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND")
_TOKEN = re.compile(r'\s*("(?:[^"]|"")+"|[A-Za-z_]\w*|\d+|[(),])')


class _Parser:
    """A recursive descent parser of one type."""

    def __init__(self, text: str, extensions):
        self.text = text
        self.extensions = extensions
        self.tokens: list[str] = []
        position = 0
        text = text.rstrip()
        while position < len(text):
            match = _TOKEN.match(text, position)
            if match is None:
                raise self.error()
            self.tokens.append(match[1])
            position = match.end()

    def error(self, reason: str | None = None) -> ValueError:
        return ValueError(
            f"Invalid column type {self.text!r}: {reason or 'not an ISO SQL type'}"
        )

    def take(self, *words: str) -> bool:
        """Consume ``words``, when they come next."""
        if [token.upper() for token in self.tokens[: len(words)]] != list(words):
            return False
        del self.tokens[: len(words)]
        return True

    def next(self) -> str:
        if not self.tokens:
            raise self.error("it ends too soon")
        return self.tokens.pop(0)

    def numbers(self, most: int) -> list[int]:
        """The numbers of an optional ``(n)`` or ``(n, m)``."""
        if not self.take("("):
            return []
        found = []
        while True:
            token = self.next()
            if not token.isdigit():
                raise self.error(f"expected a number, not {token!r}")
            found.append(int(token))
            if self.take(")"):
                break
            if not self.take(","):
                raise self.error("expected ',' or ')'")
        if len(found) > most:
            raise self.error("too many numbers in the parentheses")
        return found

    def parse(self) -> ColumnType:
        kind = self.type()
        if self.tokens:
            raise self.error(f"unexpected {self.tokens[0]!r}")
        return kind

    def type(self) -> ColumnType:
        name = next((n for w, n in _SPELLINGS.items() if self.take(*w)), None)
        if name is None:
            word = self.next().upper()
            if word not in self.extensions:
                raise self.error()
            kind = ColumnType(word)
        elif name in ("CHAR", "VARCHAR", "BINARY", "VARBINARY"):
            kind = self.string(name)
        elif name in ("CLOB", "BLOB"):
            kind = ColumnType("VARCHAR" if name == "CLOB" else "VARBINARY")
        elif name == "DECIMAL":
            kind = self.decimal()
        elif name == "FLOAT":
            kind = self.float()
        elif name in ("TIME", "TIMESTAMP"):
            kind = self.time(name)
        elif name == "INTERVAL":
            kind = self.interval()
        elif name == ROW:
            kind = self.row()
        else:
            kind = ColumnType(name)
        if self.take("ARRAY"):
            kind = replace(kind, array=True)
            if self.take("ARRAY"):
                raise self.error("nested arrays are not supported")
        return kind

    def string(self, name: str) -> ColumnType:
        numbers = self.numbers(1)
        if numbers == [0]:
            raise self.error("the length must be at least 1")
        if numbers:
            return ColumnType(name, length=numbers[0])
        # ISO: CHAR is CHAR(1). VARCHAR without a length is Debussy's extension.
        return ColumnType(name, length=None if name.startswith("VAR") else 1)

    def decimal(self) -> ColumnType:
        numbers = self.numbers(2)
        if not numbers:
            precision, scale = DEFAULT_DECIMAL
        else:
            precision, scale = [*numbers, 0][:2]
        if precision < 1 or scale > precision:
            raise self.error("the scale must be between 0 and the precision")
        return ColumnType("DECIMAL", precision=precision, scale=scale)

    def float(self) -> ColumnType:
        digits = (self.numbers(1) or [DOUBLE_DIGITS])[0]
        if not 1 <= digits <= DOUBLE_DIGITS:
            raise self.error(f"the precision must be between 1 and {DOUBLE_DIGITS}")
        return ColumnType("REAL" if digits <= REAL_DIGITS else "DOUBLE PRECISION")

    def seconds(self) -> int | None:
        """The digits of the fractional seconds, or ``None`` when not given."""
        numbers = self.numbers(1)
        if numbers and numbers[0] > NANOSECONDS:
            raise self.error("fractional seconds go up to nanoseconds (9)")
        return numbers[0] if numbers else None

    def time(self, name: str) -> ColumnType:
        precision = self.seconds()
        if precision is None:
            precision = MICROSECONDS
        if self.take("WITH", "TIME", "ZONE"):
            if name == "TIME":
                raise self.error("TIME WITH TIME ZONE is not supported")
            name = "TIMESTAMP WITH TIME ZONE"
        else:
            self.take("WITHOUT", "TIME", "ZONE")
        return ColumnType(name, precision=precision)

    def interval(self) -> ColumnType:
        start, text = self.interval_field()
        if start is None:
            return ColumnType("INTERVAL")
        if self.take("TO"):
            end, end_text = self.interval_field()
            # YEAR and MONTH do not mix with the days and times.
            if end is None or end <= start or (start < 2) != (end < 2):
                raise self.error("the interval's fields do not go together")
            text += f" TO {end_text}"
        return ColumnType("INTERVAL", qualifier=text)

    def interval_field(self) -> tuple[int | None, str]:
        for number, name in enumerate(_INTERVAL_FIELDS):
            if self.take(name):
                numbers = self.numbers(2 if name == "SECOND" else 1)
                shown = f"({', '.join(map(str, numbers))})" if numbers else ""
                return number, name + shown
        return None, ""

    def row(self) -> ColumnType:
        if not self.take("("):
            return ColumnType(ROW)
        fields = []
        while True:
            name = self.next()
            if name.startswith('"'):
                name = name[1:-1].replace('""', '"')
            elif not re.match(r"[A-Za-z_]", name):
                raise self.error(f"expected a field name, not {name!r}")
            fields.append((name, self.type()))
            if self.take(")"):
                return ColumnType(ROW, fields=tuple(fields))
            if not self.take(","):
                raise self.error("expected ',' or ')'")


def unsupported(column: dict, reason: str) -> ValueError:
    """The error of a ``column`` a warehouse has no type for."""
    return ValueError(f"Column {column.get('name')}: {reason}")


def too_precise(kind: ColumnType, target: str, most: int) -> str:
    """The reason to refuse a ``DECIMAL`` with more digits than ``target`` holds."""
    return (
        f"{target} has no type that holds {kind} exactly: its DECIMAL has at most "
        f"{most} digits. Declare the precision the column needs, for example "
        f"DECIMAL({most}, 20) with type_system: {ISO}"
    )


def is_exact_time(kind: ColumnType) -> bool:
    """Whether ``kind`` has fractional seconds finer than microseconds.

    Python, pandas and Spark hold times in microseconds, and the nanoseconds of Parquet
    end in the year 2262. So the files of the raw vault have these values as text, such
    as ``2024-01-31 12:00:00.1234567``, and the warehouse converts them.
    """
    return kind.name in TIMES and (kind.precision or 0) > MICROSECONDS


def fit_seconds(column: dict, kind: ColumnType, most: int, target: str) -> ColumnType:
    """``kind`` with at most ``most`` digits of fractional seconds.

    ``target``, a database or a warehouse, keeps no more. The digits it loses are a
    warning, not an error, so a difference between two databases does not stop a pipeline.
    """
    if kind.name not in TIMES or (kind.precision or 0) <= most:
        return kind
    log.warning(
        "Column %s: %s has %d digits of fractional seconds, and %s keeps %d: the others "
        "are lost. To keep them, declare it as VARCHAR and cast it to text in the query",
        column.get("name"),
        kind,
        kind.precision,
        target,
        most,
    )
    return replace(kind, precision=most)


def iso_spelling(
    column: NativeColumn, name: str | None, undecidable: str | None = None
) -> str:
    """The ISO type ``name`` with the parameters of ``column``.

    A ``name`` that has its own, such as ``CHAR(36)``, keeps them. Raises ``ValueError``
    when there is no ``name`` (``undecidable`` says why) or when it needs a parameter that
    the column does not have.
    """
    reason = undecidable or f"no {ISO} type for {column.type}"
    if name == "DECIMAL":
        if column.precision is None:
            reason = (
                f"{column.type} without a precision holds numbers of any size; declare "
                "the DECIMAL(precision, scale) the column needs"
            )
            name = None
        else:
            # Some databases have a scale over the precision, or below 0.
            scale = column.scale or 0
            precision = max(column.precision - min(scale, 0), scale)
            return str(ColumnType(name, precision=precision, scale=max(scale, 0)))
    if name is None:
        raise unsupported({"name": column.name}, reason)
    if name in ("CHAR", "VARCHAR", "BINARY", "VARBINARY"):
        length = column.length if column.length and column.length > 0 else None
        if length is None and not name.startswith("VAR"):
            name = f"VAR{name}"
        return str(ColumnType(name, length=length))
    if name in TIMES:
        seconds = MICROSECONDS if column.seconds is None else column.seconds
        return str(ColumnType(name, precision=seconds))
    return name


def _declared(name: str) -> dict:
    from debussy.registry.providers import declared

    return declared(name)


def _names(type_system: str) -> dict[str, str]:
    """The type names of a declared ``type_system`` and their ISO types."""
    module, _, name = _declared("TYPE_SYSTEMS")[type_system].partition(":")
    return getattr(import_module(module), name)


def type_systems() -> tuple[str, ...]:
    """The names ``type_system`` takes."""
    return (ISO, *_declared("TYPE_SYSTEMS"))


def default_type_system_name() -> str:
    """The type system of a definition that names none, until Debussy 3.0."""
    return _declared("DEFAULT_TYPE_SYSTEM")["name"]


def default_type_system(what: str) -> str:
    """The type system of ``what``, which names none, with a deprecation warning."""
    name = default_type_system_name()
    deprecated(
        f"{what} has no type_system: its column types are read as {name}. "
        f"Set type_system: {ISO} and use ISO SQL types (debussy migrate does), or "
        f"type_system: {name} to keep the names. The default becomes {ISO} in "
        "Debussy 3.0.",
        stacklevel=4,
    )
    return name


def iso_name(text: str, type_system: str) -> str:
    """The ISO spelling of ``text``, a type of ``type_system``."""
    if type_system == ISO:
        return text
    if type_system not in type_systems():
        raise ValueError(
            f"Unknown type_system {type_system!r}: use one of {list(type_systems())}"
        )
    names = _names(type_system)
    name = text.strip().upper()
    if name in names:
        return names[name]
    if name in _declared("EXTENSION_TYPES"):
        return name
    raise ValueError(
        f"Invalid column type {text!r}: type_system {type_system} has "
        f"{', '.join(sorted(names))}. Types with parameters need type_system: {ISO}"
    )


def parse(text: str, type_system: str = ISO) -> ColumnType:
    """The type ``text`` names in ``type_system``.

    Raises ``ValueError`` when it is not one, or not one Debussy supports.
    """
    if not isinstance(text, str) or not text.strip():
        raise ValueError(f"Invalid column type {text!r}: expected its name")
    try:
        return _Parser(
            iso_name(text, type_system), _declared("EXTENSION_TYPES")
        ).parse()
    except ValueError as error:
        for system in type_systems()[1:] if type_system == ISO else ():
            iso = _names(system).get(text.strip().upper())
            if iso:
                raise ValueError(
                    f"{error}. It is a type of type_system {system}: use {iso}"
                ) from None
        raise


def resolve(
    name: str | None, text: str, type_system: str, has_fields: bool = False
) -> tuple[str, str | None, list[tuple[str, str]]]:
    """The type of the column ``name`` in ISO, as a table holds it.

    Returns its scalar type or ``ROW``, the mode ``REPEATED`` when it is an
    ``ARRAY`` (else ``None``), and the names and types written inside a ``ROW(...)``.
    ``has_fields`` tells whether the column has ``fields`` of its own.
    """
    try:
        kind = parse(text, type_system)
        if kind.name != ROW and has_fields:
            raise ValueError(f"only a {ROW} has fields, not {kind}")
        if kind.fields and has_fields:
            raise ValueError(f"give its fields once, in fields or inside {ROW}(...)")
        if kind.name == ROW and not kind.fields and not has_fields:
            raise ValueError(f"a {ROW} needs fields")
    except ValueError as error:
        raise ValueError(f"Column {name}: {error}") from None
    return (
        str(replace(kind, fields=(), array=False)),
        REPEATED if kind.array else None,
        [(field, str(inner)) for field, inner in kind.fields],
    )


def iso_column(column: dict, type_system: str) -> dict:
    """``column`` with its ``type``, and the ones of its ``fields``, in ISO."""
    fields = [field for field in column.get("fields") or [] if field]
    text = column.get("type")
    if text is None:
        text, type_system = "VARCHAR", ISO
    kind, mode, inline = resolve(column.get("name"), text, type_system, bool(fields))
    result = {**column, "type": kind}
    if mode:
        result["mode"] = mode
    if inline:
        fields, type_system = [{"name": n, "type": t} for n, t in inline], ISO
    if fields:
        result["fields"] = [iso_column(field, type_system) for field in fields]
    return result


def iso_types(column_types: dict[str, str], type_system: str | None) -> dict:
    """The ``column_types`` param of an action (name -> type), in ISO."""
    if not column_types or type_system == ISO:
        return column_types
    if type_system is None:
        type_system = default_type_system("An action's column_types param")
    return {name: str(parse(text, type_system)) for name, text in column_types.items()}


def iso_columns(columns: list | None, type_system: str | None) -> list | None:
    """The ``columns`` param of an action, with ISO types (``iso_column``).

    ``type_system`` is the action's param. Without it the types are read as in a table
    definition that names none.
    """
    if not columns:
        return columns
    if type_system is None:
        type_system = default_type_system("An action's columns param")
    return [iso_column(column, type_system) for column in columns if column]
