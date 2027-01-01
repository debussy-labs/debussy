"""The table definition of an ingestion: written from the source, or compared with it."""

import re
from dataclasses import dataclass
from importlib import import_module

import yaml

from debussy.core.contracts import types
from debussy.core.contracts.table import Table
from debussy.core.contracts.types import ColumnType, NativeColumn

TIMESTAMP = "TIMESTAMP WITH TIME ZONE"
#: The columns the ingestion adds -> type and description.
PARTITION_COLUMNS = {
    "_load_flag": (
        "VARCHAR",
        "incr = incremental data ingestion; full = full data ingestion",
    ),
    "_ts_window_start": (TIMESTAMP, "Ingestion window start at source timezone"),
    "_ts_window_end": (TIMESTAMP, "Ingestion window end at source timezone"),
    "_ts_logical": (TIMESTAMP, "The run logical date"),
    "_ts_ingestion": (TIMESTAMP, "Clock time when the ingestion run started"),
}
HASH_KEY = "_hash_key"
HASH_KEY_DESCRIPTION = (
    "An MD5 surrogate hash key used to uniquely identify each record of the source"
)
PARTITION_FIELD = "_ts_window_start"
#: The type of a column whose own needs a choice, with a comment that says which.
TO_DECIDE = "VARCHAR"

#: The length of a rendered ``destination_partition`` (``20260102``) -> its granularity.
_GRANULARITIES = {4: "YEAR", 6: "MONTH", 8: "DAY", 10: "HOUR"}
_TEMPLATE = re.compile(r"\{\{.*?\}\}", re.DOTALL)
_PARTITION_KEY = re.compile(r"(?:^|/)\s*(\w+)\s*=")


@dataclass(frozen=True)
class SourceColumn:
    """A column of the source, with its ISO type."""

    name: str
    type: str
    nullable: bool
    comment: str | None
    #: Why the type needs a choice, or ``None``. When the source's type has no ISO one,
    #: ``type`` is ``TO_DECIDE``.
    reason: str | None = None
    #: Whether ``type`` is the one of the source.
    is_known: bool = True


def type_choices(name: str, columns: list[SourceColumn]) -> list[str]:
    """What to say of each column of ``name`` whose type needs a choice."""
    return [
        f"{name}.{column.name} is written as {column.type} with a TODO: {column.reason}"
        for column in columns
        if column.reason
    ]


def source_columns(
    columns: list[NativeColumn], iso_type, warehouse: str | None
) -> list[SourceColumn]:
    """The ``columns`` with their ISO types, and what needs a choice.

    ``iso_type`` is the database's, and ``warehouse`` the name of the one that gets the
    columns, which may have no type for them.
    """
    to_warehouse = _warehouse_type(warehouse)
    found = []
    for column in columns:
        reason = None
        is_known = True
        try:
            iso = iso_type(column)
        except ValueError as error:
            iso, reason, is_known = TO_DECIDE, _reason(error, column.name), False
        else:
            try:
                to_warehouse(
                    types.iso_column({"name": column.name, "type": iso}, types.ISO)
                )
            except ValueError as error:
                reason = _reason(error, column.name)
        found.append(
            SourceColumn(
                column.name, iso, column.nullable, column.comment, reason, is_known
            )
        )
    return found


def _warehouse_type(warehouse: str | None):
    from debussy.registry.providers import declared

    module = declared("WAREHOUSES").get(warehouse)
    if module is None:
        return lambda column: None
    return getattr(import_module(module), "column_type", lambda column: None)


def _reason(error: ValueError, name: str) -> str:
    return " ".join(str(error).split()).removeprefix(f"Column {name}: ")


def partition_columns(storage_partition_schema: str | None) -> list[str]:
    """The keys of a ``storage_partition_schema``, which are columns of the raw table."""
    return _PARTITION_KEY.findall(_TEMPLATE.sub("", storage_partition_schema or ""))


def granularity(destination_partition: str | None) -> str:
    """The granularity of a rendered ``destination_partition``."""
    return _GRANULARITIES.get(len((destination_partition or "").strip()), "DAY")


def yaml_scalar(value: str) -> str:
    """``value`` as a YAML scalar in one line."""
    text = " ".join(str(value).split())
    return yaml.safe_dump(
        text, width=float("inf"), allow_unicode=True, explicit_end=False
    ).split("\n")[0]


def _plain(text: str) -> str:
    """``text`` from the database, without what the YAML loader takes as a variable."""
    return re.sub(r"\$+(?=\{)", "", text)


def _field(name, data_type, required=False, description=None, reason=None) -> list[str]:
    lines = [f"  - name: {yaml_scalar(name)}"]
    comment = f"  # TODO: {_plain(reason)}" if reason else ""
    lines.append(f"    data_type: {data_type}{comment}")
    if required:
        lines.append("    constraint: REQUIRED")
    if description:
        lines.append(f"    description: {yaml_scalar(_plain(description))}")
    return lines


def render(
    columns: list[SourceColumn],
    partition_keys: list[str],
    granularity: str,
    description: str | None = None,
) -> str:
    """The table definition, in YAML."""
    lines = [f"type_system: {types.ISO}"]
    if description and description.strip():
        lines.append(f"description: {yaml_scalar(_plain(description))}")
    lines.append("fields:")
    for column in columns:
        array = types.parse(column.type).array
        lines += _field(
            column.name,
            column.type,
            required=not (column.nullable or array),
            description=column.comment,
            reason=column.reason,
        )
    for key in partition_keys:
        known = PARTITION_COLUMNS.get(key)
        kind, description = known or ("VARCHAR", None)
        reason = None if known else "the type of this partition key"
        lines += _field(key, kind, description=description, reason=reason)
    lines += _field(HASH_KEY, "VARCHAR", description=HASH_KEY_DESCRIPTION)
    if PARTITION_FIELD in partition_keys:
        lines += [
            "partitioning:",
            f"  field: {PARTITION_FIELD}",
            "  type: time",
            f"  granularity: {granularity}",
        ]
    return "\n".join(lines) + "\n"


@dataclass(frozen=True)
class Difference:
    """A column whose definition differs from the source."""

    #: ``missing`` in the definition, ``retyped`` in the source, or ``extra``: not in the
    #: source.
    kind: str
    column: str
    #: Its type in the definition, ``None`` when it is missing there.
    declared: str | None
    #: Its type in the source, ``None`` when it is not there.
    source: str | None

    def __str__(self) -> str:
        if self.declared and self.source:
            types_ = f": {self.declared}, now {self.source}"
        else:
            types_ = f" ({self.declared or self.source})"
        return f"{self.kind:<8} {self.column}{types_}"


def differences(
    table: Table, columns: list[SourceColumn], partition_keys: list[str]
) -> list[Difference]:
    """How the definition ``table`` differs from the ``columns`` of the source.

    A column declared with a type that holds every value of the source's is the same, and
    so is one whose type was the user's choice. ``constraint`` is not compared.
    """
    added = {key.lower() for key in (*partition_keys, HASH_KEY)}
    declared = {
        field.name.lower(): field
        for field in table.schema.fields
        if field.name.lower() not in added
    }
    found = []
    for column in columns:
        field = declared.pop(column.name.lower(), None)
        if field is None:
            found.append(Difference("missing", column.name, None, column.type))
        elif column.is_known:
            array = (field.mode or "").upper() == types.REPEATED
            kind = types.parse(f"{field.type} ARRAY" if array else field.type)
            if not holds(kind, types.parse(column.type)):
                found.append(Difference("retyped", column.name, str(kind), column.type))
    found += [
        Difference("extra", field.name, field.type, None) for field in declared.values()
    ]
    return found


#: The integers, with the digits of their values.
_INTEGERS = {"SMALLINT": 5, "INTEGER": 10, "BIGINT": 19}
#: The types whose name is another one with fewer limits.
_WIDER = {"CHAR": "VARCHAR", "BINARY": "VARBINARY", "REAL": "DOUBLE PRECISION"}


def holds(declared: ColumnType, source: ColumnType) -> bool:
    """Whether every value of ``source`` fits in ``declared``."""
    if declared == source:
        return True
    if declared.array != source.array:
        return False
    if declared.name == "VARCHAR" and source.name == "JSON":
        return declared.length is None
    if source.name in _INTEGERS:
        digits = _INTEGERS[source.name]
        if declared.name == "DECIMAL":
            return _digits(declared)[0] >= digits
        return _INTEGERS.get(declared.name, 0) >= digits
    if declared.name not in (source.name, _WIDER.get(source.name)):
        return False
    if source.name == "DECIMAL":
        pairs = zip(_digits(declared), _digits(source), strict=True)
        return all(most >= needed for most, needed in pairs)
    if source.name in types.TIMES:
        return _seconds(declared) >= _seconds(source)
    if source.name in ("CHAR", "VARCHAR", "BINARY", "VARBINARY"):
        return declared.length is None or (
            source.length is not None and declared.length >= source.length
        )
    # A DOUBLE PRECISION for a REAL; else only the parameters differ.
    return declared.name != source.name


def _digits(kind: ColumnType) -> tuple[int, int]:
    """The digits of a ``DECIMAL`` before and after the point."""
    scale = kind.scale or 0
    return (kind.precision or 0) - scale, scale


def _seconds(kind: ColumnType) -> int:
    return types.MICROSECONDS if kind.precision is None else kind.precision
