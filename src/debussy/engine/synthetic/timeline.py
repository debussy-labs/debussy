"""How many rows a table has at any time, and when each one was created.

Rows are numbered from 1 in the order of their creation. The time is cut into cells: the
history before the pipeline's ``start_date``, which has the initial rows, then one per
minute, hour or day, each with its own count. The rows of a cell are spread evenly over it,
with a random part. All of it follows from the table's ``volume``, the seed and
``start_date``, whatever the intervals of the runs. Times are microseconds since 1970, UTC.
"""

import datetime as dt

import numpy as np

from debussy.engine.synthetic import draws
from debussy.engine.synthetic.definitions import Volume

_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
_MICROSECOND = dt.timedelta(microseconds=1)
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
        history = volume.history // _MICROSECOND
        starts, width = np.zeros(0, dtype=np.int64), _UNITS["day"]
        counts = np.zeros(0, dtype=np.int64)
        if volume.rate and until > start:
            # The hours of a day need cells of an hour.
            unit = "hour" if volume.hour_of_day and volume.per == "day" else volume.per
            width = _UNITS[unit]
            starts = start + width * np.arange(-((start - until) // width))
            means = volume.rate * width / _UNITS[volume.per]
            means = means * _seasonality(volume, starts, timezone)
            counts = _counts(volume, means, draws.Stream(seed, name, "volume"))
        self._starts = np.concatenate([[start - history], starts])
        self._widths = np.concatenate([[history], np.full(len(starts), width)])
        #: The rows before each cell, and the total.
        self._before = np.cumsum(np.concatenate([[0, volume.initial], counts]))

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


def _seasonality(volume: Volume, starts, timezone: str):
    """The weight of each cell, by its hour and weekday in ``timezone``; 1 on average."""
    weights = np.ones(len(starts))
    if not (volume.hour_of_day or volume.weekday):
        return weights
    import pandas as pd

    local = pd.DatetimeIndex(starts.astype("datetime64[us]"), tz="UTC")
    local = local.tz_convert(timezone)
    for given, position in (
        (volume.hour_of_day, local.hour),
        (volume.weekday, local.day_of_week),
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
