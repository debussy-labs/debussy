"""The rows a run changes, and the intervals before it."""

import datetime as dt
from zoneinfo import ZoneInfo

import numpy as np
import pytest

from debussy.engine.synthetic.changes import Windows, changes
from debussy.engine.synthetic.definitions import read_tables
from debussy.engine.synthetic.timeline import Timeline, microseconds
from tests.engine_synthetic.tables import column, table

START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
HOUR = dt.timedelta(hours=1)


def _days(first: dt.date, count: int) -> list[tuple]:
    days = (first + dt.timedelta(days=n) for n in range(count))
    return [(day.year, day.month, day.day) for day in days]


def _local(zone: str, *date) -> dt.datetime:
    return dt.datetime(*date, tzinfo=ZoneInfo(zone)).astimezone(dt.UTC)


def _midnights(zone: str, *dates) -> list[dt.datetime]:
    return [_local(zone, *date) for date in dates]


@pytest.mark.parametrize(
    ("zone", "bounds"),
    [
        ("UTC", [START + n * HOUR for n in range(30)]),
        ("UTC", [START + n * HOUR / 4 for n in range(30)]),
        # The first interval may start after the start_date.
        ("UTC", [START, *(START + (n + 0.75) * HOUR for n in range(5))][1:]),
        # Both days with another number of hours.
        (
            "America/New_York",
            _midnights("America/New_York", *_days(dt.date(2026, 1, 1), 330)),
        ),
        (
            "America/New_York",
            [_local("America/New_York", 2026, 10, 30) + n * HOUR for n in range(80)],
        ),
        (
            "UTC",
            _midnights("UTC", *((2026 + m // 12, m % 12 + 1, 1) for m in range(30))),
        ),
        (
            "UTC",
            _midnights("UTC", *((2026 + m // 4, m % 4 * 3 + 1, 1) for m in range(30))),
        ),
        ("UTC", _midnights("UTC", *((2026 + y, 1, 1) for y in range(30)))),
        (
            "Asia/Tokyo",
            [_local("Asia/Tokyo", 2026, 1, 1) + n * 168 * HOUR for n in range(9)],
        ),
    ],
    ids=[
        "hour",
        "quarter",
        "late",
        "day",
        "dst hour",
        "month",
        "quarter year",
        "year",
        "week",
    ],
)
def test_the_intervals_are_numbered_from_the_first(zone, bounds):
    anchor = START if zone == "UTC" else bounds[0]
    for number, (start, end) in enumerate(zip(bounds, bounds[1:], strict=False)):
        windows = Windows(anchor, start, end, zone)
        assert windows.number == number
        assert [windows.start(n) for n in range(number + 1)] == [
            microseconds(moment) for moment in bounds[: number + 1]
        ]


def _table(**more):
    movement = table(
        columns=[
            column("price", "INTEGER", {"poisson": {"lam": 9}}),
            column("gone", "TIMESTAMP", {"constant": None}),
        ],
        volume={"initial": 300, "per_hour": 40},
        **more,
    )
    return read_tables([movement])["things"]


UPDATES = {"fraction_per_window": 0.1, "columns": {"price": {"regenerate": True}}}
DELETES = {"fraction_per_window": 0.05, "column": "gone"}


def _run(found, number: int):
    start, end = START + number * HOUR, START + (number + 1) * HOUR
    timeline = Timeline(
        found.volume, 42, "things", microseconds(START), microseconds(end)
    )
    windows = Windows(START, start, end, "UTC")
    changed = changes(
        found, timeline, 42, windows, microseconds(start), microseconds(end)
    )
    return changed, timeline, microseconds(start), microseconds(end)


@pytest.mark.parametrize("chunk", [1_000_000, 200])
def test_each_run_counts_the_changes_of_the_ones_before(monkeypatch, chunk):
    monkeypatch.setattr("debussy.engine.synthetic.changes._CHUNK", chunk)
    found = _table(updates=UPDATES, soft_deletes=DELETES)
    versions, deleted, total = {}, set(), 0
    for number in range(30):
        changed, timeline, start, end = _run(found, number)
        assert (np.diff(changed.rows) > 0).all()
        assert ((changed.moments >= start) & (changed.moments < end)).all()
        assert (timeline.created(changed.rows) < start).all()
        columns = (changed.rows, changed.versions, changed.deleted)
        for row, version, gone in zip(*(c.tolist() for c in columns), strict=True):
            assert row not in deleted, "a deleted row does not change"
            before = versions.get(row, 0)
            assert version in ((before, before + 1) if gone else (before + 1,))
            versions[row] = version
            if gone:
                deleted.add(row)
            total += 1
    assert max(versions.values()) > 3
    assert total > 1000


def test_the_part_of_the_rows_that_changes():
    changed, timeline, start, _ = _run(_table(updates=UPDATES), 200)
    before = timeline.rows_before(start)[0]
    assert len(changed.rows) / before == pytest.approx(0.1, abs=0.01)
    assert changed.versions.mean() == pytest.approx(11, rel=0.1)
    assert not changed.deleted.any()


def test_a_table_that_does_not_change():
    changed, *_ = _run(_table(), 5)
    assert len(changed.rows) == 0
