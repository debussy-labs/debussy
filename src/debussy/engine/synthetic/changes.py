"""The rows a run updates or deletes, and how many times each one changed before.

Each row that is older than a run's interval has the same chance of changing in it, and
the interval's number decides which ones do. So the changes of the earlier intervals can be
counted, with no need to read the rows back.
"""

import datetime as dt
from dataclasses import dataclass
from zoneinfo import ZoneInfo

import numpy as np

from debussy.engine.synthetic import draws
from debussy.engine.synthetic.definitions import Table
from debussy.engine.synthetic.timeline import ChildTimeline, Timeline, microseconds

#: The most rows, and pairs of a row and an earlier interval, checked at a time.
_CHUNK = 1_000_000
_DAY = dt.timedelta(days=1)
#: The shortest interval counted in days, one that loses an hour to daylight saving time.
_SHORT_DAY = dt.timedelta(hours=23)


class Windows:
    """The data intervals of a pipeline, numbered from 0, its first one.

    They are counted back from the run's own interval: in calendar months or days of the
    pipeline's time zone when it is that long, since those are not all as long as each
    other. So the schedule has to be regular: every hour, day, week or month.
    """

    def __init__(
        self, anchor: dt.datetime, start: dt.datetime, end: dt.datetime, timezone: str
    ):
        self._zone = ZoneInfo(timezone)
        self._start = start
        self._length = end - start
        self._months = 0
        gone = start - anchor
        if self._length >= _SHORT_DAY:
            anchor, start, end = (
                moment.astimezone(self._zone).replace(tzinfo=None)
                for moment in (anchor, start, end)
            )
            self._start, self._length, gone = start, end - start, start - anchor
            if start.day == end.day:
                self._months = _month(end) - _month(start)
        number = (
            (_month(start) - _month(anchor)) // self._months
            if self._months
            else gone // self._length
        )
        #: The number of the run's interval.
        self.number = max(number, 0)

    def start(self, number: int) -> int:
        """When the interval ``number`` starts, in microseconds since 1970."""
        back = self.number - number
        if self._months:
            year, month = divmod(_month(self._start) - back * self._months, 12)
            start = self._start.replace(year=year, month=month + 1, day=1)
            start += _DAY * (self._start.day - 1)
        else:
            start = self._start - back * self._length
        return microseconds(start if start.tzinfo else start.replace(tzinfo=self._zone))


def _month(moment: dt.datetime) -> int:
    return moment.year * 12 + moment.month - 1


@dataclass(frozen=True)
class Changes:
    """The ``rows`` a run changes, in order."""

    rows: np.ndarray
    #: How many updates each one has had, the run's own included.
    versions: np.ndarray
    #: When it changed, in microseconds since 1970.
    moments: np.ndarray
    deleted: np.ndarray


def changes(
    table: Table,
    timeline: Timeline | ChildTimeline,
    seed: int,
    windows: Windows,
    start: int,
    end: int,
) -> Changes:
    """The changes from ``start`` to ``end`` to the rows created before ``start``."""
    chances = (
        (draws.Stream(seed, table.name, "update"), table.update_fraction),
        (draws.Stream(seed, table.name, "delete"), table.delete_fraction),
    )
    number = windows.number
    last = int(timeline.rows_before(start)[0])
    found = [np.zeros(0, dtype=np.int64)]
    if any(fraction for _, fraction in chances):
        for first in range(1, last + 1, _CHUNK):
            rows = np.arange(first, min(first + _CHUNK, last + 1))
            hit = np.zeros(len(rows), dtype=bool)
            for stream, fraction in chances:
                hit |= stream.uniform(rows, number) < fraction
            found.append(rows[hit])
    rows = np.concatenate(found)

    versions = np.zeros(len(rows), dtype=np.int64)
    alive = np.ones(len(rows), dtype=bool)
    created = timeline.created(rows) if len(rows) else rows
    size = max(_CHUNK // max(len(rows), 1), 1)
    for first in range(0, number if len(rows) else 0, size):
        numbers = np.arange(first, min(first + size, number))
        starts = np.array([windows.start(int(n)) for n in numbers])
        existed = created[:, None] < starts
        updated, deleted = (
            stream.uniform(
                np.repeat(rows, len(numbers)), np.tile(numbers, len(rows))
            ).reshape(existed.shape)
            < fraction
            for stream, fraction in chances
        )
        versions += (updated & existed).sum(axis=1)
        alive &= ~(deleted & existed).any(axis=1)

    rows, versions = rows[alive], versions[alive]
    updated, deleted = (
        stream.uniform(rows, number) < fraction for stream, fraction in chances
    )
    part = draws.Stream(seed, table.name, "moment").uniform(rows, number)
    moments = start + (part * (end - start)).astype(np.int64)
    return Changes(rows, versions + updated, moments, deleted)
