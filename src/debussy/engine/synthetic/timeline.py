"""How many rows a table has at any time, and when each one was created.

Rows are numbered from 1 in the order of their creation. The time is cut into cells: the
history before the pipeline's ``start_date``, which has the initial rows, then one per
minute, hour or day, each with its own count. The rows of a cell are spread evenly over it,
with a random part. The history is one cell too, unless the volume has seasons or grows.
The rows of a table that has some for each row of another one (``ChildTimeline``) are
created with that row. All of it follows from the table's ``volume``, the seed and
``start_date``, whatever the intervals of the runs. Times are microseconds since 1970, UTC.
"""

import datetime as dt
from collections.abc import Mapping

import numpy as np

from debussy.engine.synthetic import draws
from debussy.engine.synthetic.definitions import Table
from debussy.engine.synthetic.volumes import Children, Volume

_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
_MICROSECOND = dt.timedelta(microseconds=1)
_YEAR = 365.25 * 86_400_000_000
_UNITS = {"minute": 60_000_000, "hour": 3_600_000_000, "day": 86_400_000_000}


def microseconds(moment: dt.datetime) -> int:
    """``moment``, with a time zone, as microseconds since 1970."""
    return (moment - _EPOCH) // _MICROSECOND


class Timeline:
    """The rows of one table, from its history to the cell that has the time ``until``."""

    def __init__(
        self,
        volume: Volume,
        seed: int,
        name: str,
        start: int,
        until: int,
        timezone: str = "UTC",
    ):
        self.start = start
        self._moments = draws.Stream(seed, name, "created_at")
        # The hours of a day need cells of an hour.
        by_hour = bool(volume.hour_of_day)
        history = volume.history // _MICROSECOND
        width = _UNITS["hour" if by_hour else "day"]
        old_starts, old_widths = _history(start, history, width, volume.is_even)
        old_counts = _shared(
            volume.initial, old_widths * _weight(volume, old_starts, start, timezone)
        )
        starts, counts = np.zeros(0, dtype=np.int64), np.zeros(0, dtype=np.int64)
        if volume.rate and until > start:
            width = _UNITS["hour" if by_hour and volume.per == "day" else volume.per]
            starts = start + width * np.arange(-((start - until) // width))
            means = volume.rate * width / _UNITS[volume.per]
            means = means * _weight(volume, starts, start, timezone)
            counts = _counts(volume, means, draws.Stream(seed, name, "volume"))
        self._starts = np.concatenate([old_starts, starts])
        self._widths = np.concatenate([old_widths, np.full(len(starts), width)])
        #: The rows before each cell, and the total.
        self._before = np.cumsum(np.concatenate([[0], old_counts, counts]))

    @property
    def total(self) -> int:
        """How many rows the table has at the end of its last cell."""
        return int(self._before[-1])

    def _created(self, cell, position):
        """When the row at ``position`` (from 0) of ``cell`` was created."""
        count = self._before[cell + 1] - self._before[cell]
        part = self._moments.uniform(self._before[cell] + position + 1)
        width = self._widths[cell]
        inside = ((position + part) / count * width).astype(np.int64)
        return self._starts[cell] + np.minimum(inside, width - 1)

    def created(self, rows):
        """When each of ``rows`` was created."""
        cell = np.searchsorted(self._before, rows - 1, side="right") - 1
        return self._created(cell, rows - 1 - self._before[cell])

    def rows_before(self, moments):
        """How many rows were created before each of ``moments``."""
        moments = np.atleast_1d(np.asarray(moments, dtype=np.int64))
        cell = np.searchsorted(self._starts, moments, side="right") - 1
        inside = cell >= 0
        cell = np.maximum(cell, 0)
        count = self._before[cell + 1] - self._before[cell]
        share = (moments - self._starts[cell]) / self._widths[cell]
        position = np.minimum((share * count).astype(np.int64), count)
        # The row at that position is before the moment, or not: its random part says.
        within = position < count
        rows = self._before[cell] + position
        rows[within] += self._created(cell[within], position[within]) < moments[within]
        return np.where(inside, rows, 0)


class ChildTimeline:
    """The rows of a table that has some for each row of its parent, created with it."""

    def __init__(
        self,
        children: Children,
        seed: int,
        name: str,
        parent: "Timeline | ChildTimeline",
    ):
        self._parent = parent
        uniform = draws.Stream(seed, name, "children").uniform(
            np.arange(1, parent.total + 1)
        )
        if children.values:
            picked = draws.pick(uniform, children.weights)
            counts = np.array(children.values, dtype=np.int64)[picked]
        else:
            counts = draws.poisson(uniform, children.mean)
        #: The rows before the ones of each row of the parent, and the total.
        self._before = np.concatenate([[0], np.cumsum(counts)]).astype(np.int64)

    @property
    def total(self) -> int:
        """How many rows the table has."""
        return int(self._before[-1])

    def parents(self, rows):
        """The row of the parent that each of ``rows`` belongs to."""
        return np.searchsorted(self._before, rows - 1, side="right")

    def positions(self, rows):
        """The place of each of ``rows`` among the ones of its parent, from 1."""
        return rows - self._before[self.parents(rows) - 1]

    def created(self, rows):
        """When each of ``rows`` was created: when its parent was."""
        return self._parent.created(self.parents(rows))

    def rows_before(self, moments):
        """How many rows were created before each of ``moments``."""
        return self._before[self._parent.rows_before(moments)]


def timelines(
    tables: Mapping[str, Table], seed: int, start: int, until: int, timezone: str
) -> dict[str, Timeline | ChildTimeline]:
    """The timeline of each of ``tables``, which come after their parents."""
    found: dict[str, Timeline | ChildTimeline] = {}
    for name, table in tables.items():
        children = table.volume.children
        found[name] = (
            ChildTimeline(children, seed, name, found[children.parent])
            if children
            else Timeline(table.volume, seed, name, start, until, timezone)
        )
    return found


def _history(start: int, length: int, width: int, even: bool):
    """The starts and the widths of the cells before ``start``."""
    if even:
        return np.array([start - length]), np.array([length])
    starts = start - width * np.arange(-(-length // width), 0, -1)
    starts = np.maximum(starts, start - length)
    return starts, np.diff(starts, append=start)


def _shared(total: int, weights):
    """``total`` rows shared between cells, by their weights."""
    if not weights.sum():
        weights = np.ones(len(weights))
    ends = np.rint(np.cumsum(weights) / weights.sum() * total).astype(np.int64)
    return np.diff(ends, prepend=0)


def _weight(volume: Volume, starts, start: int, timezone: str):
    """The weight of each cell, by its growth since ``start`` and its season.

    The hour, the weekday and the month are the ones in ``timezone``, and the weights of
    each are 1 on average.
    """
    weights = np.ones(len(starts))
    if volume.is_even or not len(starts):
        return weights
    import pandas as pd

    if volume.growth:
        weights = (1 + volume.growth) ** ((starts - start) / _YEAR)
    local = pd.DatetimeIndex(starts.astype("datetime64[us]"), tz="UTC")
    local = local.tz_convert(timezone)
    for given, position in (
        (volume.hour_of_day, local.hour),
        (volume.weekday, local.day_of_week),
        (volume.month, local.month - 1),
    ):
        if given:
            weights = weights * (np.array(given) / np.mean(given))[position]
    return weights


def _counts(volume: Volume, means, stream: draws.Stream):
    if not volume.poisson:
        # A mean of 0.5 is a row in every other cell.
        return np.diff(np.floor(np.cumsum(means) + 1e-6), prepend=0).astype(np.int64)
    uniform = stream.uniform(np.arange(len(means)))
    counts = np.zeros(len(means), dtype=np.int64)
    for mean in np.unique(means):
        same = means == mean
        counts[same] = draws.poisson(uniform[same], float(mean))
    return counts
