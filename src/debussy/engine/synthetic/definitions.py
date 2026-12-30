"""The tables a ``synthetic_to_rdbms`` pipeline declares, read and checked.

``read_tables`` turns the pipeline's movements, as they are in the YAML, into ``Table``
objects. Every mistake is a ``ValueError`` that names the movement and the column.
"""

from collections.abc import Iterable
from dataclasses import dataclass, field
from graphlib import CycleError, TopologicalSorter

from debussy.engine.synthetic import convert, reading
from debussy.engine.synthetic.columns import (
    NUMERIC,
    Column,
    checked_value,
    given_column,
    read_column,
)
from debussy.engine.synthetic.volumes import DEFAULT_HISTORY, Volume, read_volume

#: The most rows a pipeline may list: every task carries them.
MAX_GIVEN_ROWS = 10_000
#: The longest text in a key: SQL Server indexes 900 bytes, of two each.
MAX_KEY_LENGTH = 450


@dataclass(frozen=True)
class ForeignKey:
    """A foreign key to the primary key of another table, or of the same one."""

    columns: tuple[str, ...]
    table: str
    references: tuple[str, ...]


@dataclass(frozen=True)
class Table:
    """The table of a movement."""

    name: str
    description: str | None
    primary_key: tuple[str, ...]
    foreign_keys: tuple[ForeignKey, ...]
    volume: Volume
    columns: dict[str, Column]
    #: The part of the earlier rows each run changes, and the columns it changes: column
    #: -> each value and the ones it may change to, or ``None`` for a new value.
    update_fraction: float = 0
    updates: dict[str, dict | None] = field(default_factory=dict)
    delete_fraction: float = 0
    deleted_at: str | None = None
    #: The rows the pipeline lists, when it does. All of them exist at any time.
    rows: tuple[dict, ...] = ()

    @property
    def parents(self) -> set[str]:
        """The other tables it references."""
        return {key.table for key in self.foreign_keys} - {self.name}

    def foreign_key_of(self, column: str) -> ForeignKey | None:
        """The foreign key that has ``column``."""
        return next((key for key in self.foreign_keys if column in key.columns), None)

    def is_nullable(self, column: Column) -> bool:
        """Whether ``column`` may be null.

        The first row has no earlier one to reference, and a function may return none.
        """
        if column.generator == "given":
            return None in column.options["values"]
        key = self.foreign_key_of(column.name)
        own = key is not None and key.table == self.name
        returned = column.generator == "callable"
        return column.null_fraction > 0 or column.is_null or own or returned


def read_tables(movements: Iterable[dict]) -> dict[str, Table]:
    """The tables of ``movements``, each after the ones it references."""
    tables: dict[str, Table] = {}
    for movement in movements:
        table = _read_table(movement)
        if table.name in tables:
            raise ValueError(f"Two movements are named {table.name!r}")
        tables[table.name] = table
    for table in tables.values():
        _check_references(table, tables)
    try:
        graph = {table.name: sorted(table.parents) for table in tables.values()}
        order = list(TopologicalSorter(graph).static_order())
    except CycleError as error:
        raise ValueError(
            "The foreign keys of the movements form a cycle, so no table can be "
            f"written first: {' -> '.join(error.args[1])}"
        ) from None
    return {name: tables[name] for name in order}


def _read_table(movement: dict) -> Table:
    name = reading.identifier(
        reading.mapping(movement, "A movement").get("name"), "movements: name"
    )
    where = f"Movement {name}"
    reading.known_keys(
        movement,
        (
            "name",
            "description",
            "primary_key",
            "foreign_keys",
            "rows",
            "volume",
            "columns",
            "updates",
            "soft_deletes",
        ),
        where,
    )
    rows = _read_rows(movement["rows"], where) if "rows" in movement else ()
    columns: dict[str, Column] = {}
    for item in reading.items(movement.get("columns"), f"{where}: columns"):
        if rows and isinstance(item, dict) and "generator" not in item:
            column = given_column(item, rows, where)
        else:
            column = read_column(item, where)
        if column.name in columns:
            raise ValueError(f"{where}: two columns are named {column.name!r}")
        columns[column.name] = column
    updates = reading.mapping(movement.get("updates") or {}, f"{where}: updates")
    deletes = reading.mapping(
        movement.get("soft_deletes") or {}, f"{where}: soft_deletes"
    )
    table = Table(
        name=name,
        description=movement.get("description"),
        primary_key=reading.identifiers(
            movement.get("primary_key"), f"{where}: primary_key"
        ),
        foreign_keys=tuple(
            _read_foreign_key(item, where)
            for item in movement.get("foreign_keys") or []
        ),
        volume=_volume(movement, rows, where),
        columns=columns,
        update_fraction=_window_fraction(updates, "columns", f"{where}: updates"),
        updates=_read_updates(updates, columns, f"{where}: updates"),
        delete_fraction=_window_fraction(deletes, "column", f"{where}: soft_deletes"),
        deleted_at=deletes.get("column"),
        rows=rows,
    )
    _check_keys(table, where)
    _check_changes(table, where)
    _check_unique_choices(table, where)
    return table


def _read_rows(value, where: str) -> tuple[dict, ...]:
    where = f"{where}: rows"
    rows = tuple(reading.mapping(row, where) for row in reading.items(value, where))
    if len(rows) > MAX_GIVEN_ROWS:
        raise ValueError(f"{where}: at most {MAX_GIVEN_ROWS} rows, not {len(rows)}")
    return rows


def _volume(movement: dict, rows: tuple[dict, ...], where: str) -> Volume:
    if not rows:
        return read_volume(movement.get("volume"), f"{where}: volume")
    if "volume" in movement:
        raise ValueError(f"{where}: a table with rows has no volume")
    history = reading.duration(DEFAULT_HISTORY, where)
    return Volume(initial=len(rows), history=history)


def _read_foreign_key(item, where: str) -> ForeignKey:
    where = f"{where}: foreign_keys"
    reading.known_keys(reading.mapping(item, where), ("columns", "references"), where)
    references = reading.mapping(item.get("references"), f"{where}: references")
    reading.known_keys(references, ("movement", "columns"), f"{where}: references")
    return ForeignKey(
        columns=reading.identifiers(item.get("columns"), f"{where}: columns"),
        table=reading.identifier(
            references.get("movement"), f"{where}: references: movement"
        ),
        references=reading.identifiers(
            references.get("columns"), f"{where}: references: columns"
        ),
    )


def _check_keys(table: Table, where: str) -> None:
    foreign = [name for key in table.foreign_keys for name in key.columns]
    for name in (*table.primary_key, *foreign):
        if name not in table.columns:
            raise ValueError(f"{where}: the key column {name} is not in columns")
        column = table.columns[name]
        length = column.type.length or MAX_KEY_LENGTH + 1
        if column.type.name in convert.TEXTS and length > MAX_KEY_LENGTH:
            raise ValueError(
                f"{where}, column {name}: a text key needs a length of at most "
                f"{MAX_KEY_LENGTH}, such as VARCHAR(50)"
            )
    key = [table.columns[name] for name in table.primary_key]
    for column in key:
        if column.generator == "callable":
            raise ValueError(
                f"{where}, column {column.name}: a function cannot make a primary key"
            )
        if table.is_nullable(column):
            raise ValueError(
                f"{where}, column {column.name}: a primary key is never null"
            )
    if not _never_repeats(table, key):
        raise ValueError(
            f"{where}: primary_key needs a column that never repeats, with the "
            "generator sequence or with unique: true (or a value for each of the rows, "
            "or the key of the parent and the position)"
        )
    if len(set(foreign)) != len(foreign):
        raise ValueError(f"{where}: a column is in two foreign keys")
    for column in table.columns.values():
        if column.generator == "given":
            continue
        if (column.generator == "reference") != (column.name in foreign):
            raise ValueError(
                f"{where}, column {column.name}: the columns of foreign_keys, and only "
                "they, have the generator reference"
            )
    for foreign_key in table.foreign_keys:
        first, *others = (table.columns[name] for name in foreign_key.columns)
        if any(other.options != first.options for other in others):
            raise ValueError(
                f"{where}: the columns {', '.join(foreign_key.columns)} are one foreign "
                "key, so their reference generators must be the same"
            )


def _never_repeats(table: Table, key: list[Column]) -> bool:
    if any(column.generator == "sequence" or column.unique for column in key):
        return True
    given = [column.options["values"] for column in key if column.generator == "given"]
    if given and len(set(zip(*given, strict=True))) == len(table.rows):
        return True
    children, names = table.volume.children, {column.name for column in key}
    return (
        children is not None
        and any(column.generator == "position" for column in key)
        and any(
            other.table == children.parent and names.issuperset(other.columns)
            for other in table.foreign_keys
        )
    )


def _check_references(table: Table, tables: dict[str, Table]) -> None:
    children = table.volume.children
    named = [key.table for key in table.foreign_keys if key.table != table.name]
    if children and named.count(children.parent) != 1:
        raise ValueError(
            f"Movement {table.name}: volume: per_parent needs one foreign key to "
            f"{children.parent}, another movement"
        )
    for column in table.columns.values():
        if column.generator == "position" and not children:
            raise ValueError(
                f"Movement {table.name}, column {column.name}: the generator position "
                "is for a table whose volume is per_parent"
            )
    for key in table.foreign_keys:
        where = f"Movement {table.name}: foreign key ({', '.join(key.columns)})"
        parent = tables.get(key.table)
        if parent is None:
            raise ValueError(f"{where}: there is no movement {key.table!r}")
        if sorted(key.references) != sorted(parent.primary_key) or len(
            key.columns
        ) != len(key.references):
            raise ValueError(
                f"{where}: it must reference the primary key of {parent.name}, "
                f"({', '.join(parent.primary_key)})"
            )
        for name, referenced in zip(key.columns, key.references, strict=True):
            own, other = table.columns[name].type, parent.columns[referenced].type
            if own != other:
                raise ValueError(
                    f"{where}: {name} is {own}, and {parent.name}.{referenced} is {other}"
                )
        _check_reference_values(table, key, parent, where)


def _check_reference_values(
    table: Table, key: ForeignKey, parent: Table, where: str
) -> None:
    columns = [table.columns[name] for name in key.columns]
    if children := table.volume.children:
        fixed = any(c.options or c.null_fraction for c in columns)
        if children.parent == parent.name and fixed:
            raise ValueError(
                f"{where}: the volume is per_parent of {parent.name}, so the reference "
                "takes no options and is never null"
            )
    options = columns[0].options or {}
    if columns[0].generator == "reference" and "weights" in options:
        parent_weights(parent, options["weights"], where)
    parents = [parent.columns[name] for name in key.references]
    if any(c.generator != "given" for c in (*columns, *parents)):
        return
    known = set(zip(*(c.options["values"] for c in parents), strict=True))
    for value in zip(*(c.options["values"] for c in columns), strict=True):
        if None not in value and value not in known:
            shown = ", ".join(map(str, value))
            raise ValueError(f"{where}: {parent.name} has no row with the key {shown}")


def parent_weights(parent: Table, name: str, where: str) -> tuple[float, ...]:
    """The weight of each of the rows of ``parent``: its field ``name``."""
    if not parent.rows:
        raise ValueError(
            f"{where}: weights are for a reference to a movement with rows, and "
            f"{parent.name} has none"
        )
    found = [_number(row.get(name)) for row in parent.rows]
    return reading.weights(found, f"{where}: the field {name} of {parent.name}'s rows")


def _number(value):
    """The number of a CSV file, which has texts only."""
    try:
        return float(value) if isinstance(value, str) else value
    except ValueError:
        return value


def _window_fraction(section: dict, other: str, where: str) -> float:
    if not section:
        return 0
    reading.known_keys(section, ("fraction_per_window", other), where)
    if not section.get(other):
        raise ValueError(f"{where}: {other} is required")
    fraction = section.get("fraction_per_window")
    return reading.number(fraction, f"{where}: fraction_per_window", low=0, high=1)


def _read_updates(updates: dict, columns: dict[str, Column], where: str) -> dict:
    found: dict[str, dict | None] = {}
    for name, change in reading.mapping(updates.get("columns") or {}, where).items():
        at = f"{where}: {name}"
        column = columns.get(name)
        if column is None:
            raise ValueError(f"{at} is not in columns")
        if column.generator not in (
            "faker",
            "choice",
            "constant",
            "callable",
            *NUMERIC,
        ):
            raise ValueError(f"{at}: the generator {column.generator} does not change")
        if column.unique:
            raise ValueError(f"{at}: a unique column does not change")
        reading.known_keys(
            reading.mapping(change, at), ("transitions", "regenerate"), at
        )
        if len(change) != 1 or change.get("regenerate", True) is not True:
            raise ValueError(f"{at}: give transitions, or regenerate: true")
        if "regenerate" in change:
            if column.generator == "constant":
                raise ValueError(f"{at}: a constant has no other value to regenerate")
            found[name] = None
            continue
        if (
            column.generator not in ("choice", "constant")
            or column.null_fraction
            or column.type.name == "JSON"
        ):
            raise ValueError(
                f"{at}: transitions are for a choice or a constant that is never null, "
                "nor JSON"
            )
        found[name] = {
            checked_value(value, column.type, at): [
                checked_value(target, column.type, at)
                for target in reading.items(targets, at)
            ]
            for value, targets in reading.mapping(change["transitions"], at).items()
        }
    return found


def _check_changes(table: Table, where: str) -> None:
    if not (table.updates or table.deleted_at):
        return
    if set(table.updates) & set(table.primary_key):
        raise ValueError(f"{where}: updates cannot change the primary key")
    if not any(c.generator == "updated_at" for c in table.columns.values()):
        raise ValueError(
            f"{where}: updates and soft_deletes need a column with the generator "
            "updated_at, which tells an ingestion what changed"
        )
    if table.deleted_at is None:
        return
    column = table.columns.get(table.deleted_at)
    if (
        column is None
        or not column.is_null
        or column.type.name not in convert.MOMENTS
        or column.name in table.updates
    ):
        raise ValueError(
            f"{where}: soft_deletes: column must be a DATE or TIMESTAMP column whose "
            "generator is {constant: null}, and not one of updates"
        )


def _check_unique_choices(table: Table, where: str) -> None:
    for column in table.columns.values():
        if not (column.unique and column.generator == "choice"):
            continue
        values = column.options["values"]
        if len({str(value) for value in values}) != len(values):
            raise ValueError(f"{where}, column {column.name}: a value repeats")
        volume = table.volume
        if volume.rate or volume.children or volume.initial > len(values):
            raise ValueError(
                f"{where}, column {column.name}: a unique choice of {len(values)} "
                f"values needs a volume of initial: {len(values)} at most, and no rate or per_parent"
            )
