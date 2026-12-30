"""The values of a table's columns, for any of its rows.

A row is its number, and a change to it is a version: 0 when it is created, then one more
for each update. ``Values`` gives the columns of the rows asked for, whatever run asks.
"""

import datetime as dt
import math
from typing import cast

import numpy as np

from debussy.engine.synthetic import convert, draws, fakes, functions
from debussy.engine.synthetic.columns import Column
from debussy.engine.synthetic.definitions import (
    ForeignKey,
    Table,
    parent_weights,
)
from debussy.engine.synthetic.timeline import ChildTimeline, Timeline

_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
#: The most distinct values of a ``zipf`` column.
ZIPF_VALUES = 1_000_000


class Values:
    """The values of ``tables``, which ``timelines`` say how many rows have."""

    def __init__(
        self,
        tables: dict[str, Table],
        timelines: dict[str, Timeline | ChildTimeline],
        seed: int,
        locale: str,
        today: dt.datetime,
    ):
        self._tables = tables
        self._timelines = timelines
        self._seed = seed
        self._locale = locale
        self._today = today
        self._pools: dict[tuple[str, str], list] = {}

    def _stream(self, table: Table, *names: str) -> draws.Stream:
        return draws.Stream(self._seed, table.name, *names)

    def frame(self, table: Table, rows, versions=0, moments=None, deleted=None):
        """The columns of ``rows`` as a DataFrame of Python values.

        ``versions`` is how many times each row changed, ``moments`` when it last did
        (without it, the rows are new), and ``deleted`` whether that deleted it.
        """
        import pandas as pd

        versions = np.broadcast_to(np.asarray(versions, dtype=np.int64), rows.shape)
        columns: dict[str, list] = {}
        for column in table.columns.values():
            if column.generator == "updated_at" and moments is not None:
                values = _moments(moments, column)
            elif column.name == table.deleted_at and deleted is not None:
                times = _moments(moments, column)
                pairs = zip(times, deleted, strict=True)
                values = [time if gone else None for time, gone in pairs]
            elif column.generator == "callable":
                turns = versions if column.name in table.updates else 0
                values = self._returned(table, column, rows, turns, columns)
            elif column.name in table.updates:
                values = self._changed(table, column, rows, versions)
            else:
                values = self.column(table, column, rows)
            columns[column.name] = values
        return pd.DataFrame(
            {name: pd.Series(found, dtype=object) for name, found in columns.items()}
        )

    def _returned(self, table: Table, column: Column, rows, turns, earlier) -> list:
        """What the function of ``column`` returns, given the ``earlier`` columns."""
        found = functions.values(
            column,
            self._stream(table, column.name),
            rows,
            turns,
            earlier,
            f"Movement {table.name}, column {column.name}",
        )
        return self._with_nulls(table, column, column.name, rows, turns, found)

    def _changed(self, table: Table, column: Column, rows, versions) -> list:
        if table.updates[column.name] is None:
            return self.column(table, column, rows, versions)
        return self.path(table, column, rows, versions)

    def path(self, table: Table, column: Column, rows, versions) -> list:
        """The values after ``versions`` steps of the column's transitions."""
        transitions = table.updates[column.name] or {}
        stream = self._stream(table, column.name, "step")
        values = self.column(table, column, rows)
        for step in range(1, int(versions.max(initial=0)) + 1):
            moving = [
                position
                for position in np.flatnonzero(versions >= step)
                if values[position] in transitions
            ]
            if not moving:
                break
            for position, part in zip(
                moving, stream.uniform(rows[moving], step), strict=True
            ):
                targets = transitions[values[position]]
                values[position] = targets[int(part * len(targets))]
        return values

    def column(self, table: Table, column: Column, rows, turns=0) -> list:
        """The values of ``column`` for ``rows``; other ones for each of ``turns``."""
        if not len(rows):
            return []
        key = table.foreign_key_of(column.name)
        if key is not None and column.generator == "reference":
            values = self._reference(table, column, key, rows)
        else:
            values = self._generated(table, column, rows, turns)
        # The columns of a foreign key are null together.
        shared = "+".join(key.columns) if key else column.name
        return self._with_nulls(table, column, shared, rows, turns, values)

    def _with_nulls(
        self, table: Table, column: Column, shared: str, rows, turns, values: list
    ) -> list:
        if not column.null_fraction:
            return values
        part = self._stream(table, shared, "null").uniform(rows, turns)
        nulls = part < column.null_fraction
        return [
            None if null else value for null, value in zip(nulls, values, strict=True)
        ]

    def _generated(self, table: Table, column: Column, rows, turns) -> list:
        generator, options = column.generator, column.options
        if column.is_null or generator == "constant":
            return [options] * len(rows)
        if generator in ("created_at", "updated_at"):
            return _moments(self._timelines[table.name].created(rows), column)
        if generator == "sequence":
            numbers = options["start"] + options["step"] * (rows - 1)
            return [
                _sequence_value(number, table, column) for number in numbers.tolist()
            ]
        if generator == "position":
            positions = self._children(table).positions(rows).tolist()
            return [convert.convert(position, column.type) for position in positions]
        if generator == "given" or (generator == "choice" and column.unique):
            return [options["values"][row - 1] for row in rows.tolist()]
        part = self._stream(table, column.name).uniform(rows, turns)
        if generator == "choice":
            found = draws.pick(part, options["weights"])
            return [options["values"][position] for position in found.tolist()]
        if generator == "faker":
            pool = self._pool(table, column)
            picked = [pool[position] for position in (part * len(pool)).astype(int)]
            if not column.unique:
                return picked
            pairs = zip(picked, rows.tolist(), strict=True)
            return [_unique(text, row, column) for text, row in pairs]
        second = self._stream(table, column.name, "second").uniform(rows, turns)
        numbers = _numbers(column, part, second)
        return [convert.convert(number, column.type) for number in numbers.tolist()]

    def _reference(self, table: Table, column: Column, key: ForeignKey, rows) -> list:
        parent = self._tables[key.table]
        most, referenced = self._referenced(table, column, key, parent, rows)
        name = key.references[key.columns.index(column.name)]
        values = self.column(parent, parent.columns[name], referenced)
        return [
            value if count else None for value, count in zip(values, most, strict=True)
        ]

    def _referenced(self, table, column, key, parent, rows):
        """The rows of ``parent`` that ``rows`` reference, and how many there were."""
        children = table.volume.children
        if children and children.parent == parent.name:
            return np.ones(len(rows)), self._children(table).parents(rows)
        if parent is table:
            # Only an earlier row: the first one has none, and stays null.
            most = rows - 1
        elif parent.rows:
            most = np.full(len(rows), len(parent.rows))
        else:
            created = self._timelines[table.name].created(rows)
            most = np.maximum(self._timelines[parent.name].rows_before(created), 1)
        part = self._stream(table, "+".join(key.columns)).uniform(rows)
        ranks = np.maximum(most, 1)
        if "weights" in column.options:
            weights = parent_weights(parent, column.options["weights"], parent.name)
            return most, draws.pick(part, weights) + 1
        if "a" in column.options:
            return most, draws.zipf(part, column.options["a"], ranks)
        return most, (part * ranks).astype(np.int64) + 1

    def _children(self, table: Table) -> ChildTimeline:
        return cast(ChildTimeline, self._timelines[table.name])

    def _pool(self, table: Table, column: Column) -> list:
        name = (table.name, column.name)
        if name not in self._pools:
            where = f"Movement {table.name}, column {column.name}"
            found = fakes.pool(
                column.options["provider"],
                column.options["args"],
                fakes.seed(self._seed, *name),
                self._locale,
                self._today,
                where,
            )
            try:
                self._pools[name] = [convert.convert(v, column.type) for v in found]
            except ValueError as error:
                raise ValueError(f"{where}: {error}") from None
        return self._pools[name]


def _moments(microseconds, column: Column) -> list:
    return [
        convert.convert(_EPOCH + dt.timedelta(microseconds=value), column.type)
        for value in np.asarray(microseconds).tolist()
    ]


def _sequence_value(number: int, table: Table, column: Column):
    try:
        return convert.convert(number, column.type, strict=True)
    except ValueError as error:
        raise ValueError(
            f"Movement {table.name}, column {column.name}: the sequence reached a "
            f"number the column does not hold: {error}"
        ) from None


def _unique(text: str | None, row: int, column: Column) -> str:
    """``text`` with the number of its row, before the ``@`` of an e-mail."""
    name, at, domain = (text or "").partition("@")
    ending = f"-{row}{at}{domain}"
    length = column.type.length
    if length is None:
        return name + ending
    if len(ending) > length:
        ending = f"-{row}"
    if len(ending) > length:
        raise ValueError(
            f"Column {column.name}: {column.type} is too short for the unique value of "
            f"row {row}"
        )
    return name[: length - len(ending)] + ending


def _numbers(column: Column, part, second):
    """The numbers of a distribution, from two uniform ones per row."""
    options = column.options
    generator = column.generator
    if generator == "uniform":
        low, high = options["low"], options["high"]
        if column.type.name in convert.INTEGERS:
            # Each integer is as likely as the others, the ends included.
            low, high = math.ceil(low), math.floor(high) + 1
            numbers = np.minimum(np.floor(low + (high - low) * part), high - 1)
        else:
            numbers = low + (high - low) * part
    elif generator == "normal":
        numbers = options["mean"] + options["sd"] * draws.normal(part, second)
    elif generator == "lognormal":
        numbers = np.exp(
            options["mean"] + options["sigma"] * draws.normal(part, second)
        )
    elif generator == "poisson":
        numbers = draws.poisson(part, options["lam"])
    else:
        numbers = draws.zipf(part, options["a"], np.int64(ZIPF_VALUES))
    if column.round is not None:
        numbers = np.round(numbers, column.round)
    if column.min is not None or column.max is not None:
        numbers = np.clip(numbers, column.min, column.max)
    return numbers
