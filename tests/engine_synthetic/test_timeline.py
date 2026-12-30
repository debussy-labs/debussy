"""The rows of a table over time."""

import datetime as dt

import numpy as np
import pytest

from debussy.engine.synthetic.definitions import Volume
from debussy.engine.synthetic.timeline import Timeline, microseconds

START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
HOUR, DAY = dt.timedelta(hours=1), dt.timedelta(days=1)


def _timeline(volume: Volume, days: int = 7, **more) -> Timeline:
    until = microseconds(START + days * DAY)
    return Timeline(volume, 42, "orders", microseconds(START), until, **more)


def _rows(timeline: Timeline, *moments) -> list[int]:
    return timeline.rows_before([microseconds(m) for m in moments]).tolist()


def test_the_initial_rows_are_spread_over_the_history():
    timeline = _timeline(Volume(1000, 100 * DAY))
    assert _rows(timeline, START - 101 * DAY, START, START + 7 * DAY) == [0, 1000, 1000]
    assert _rows(timeline, START - 50 * DAY)[0] == pytest.approx(500, abs=1)


@pytest.mark.parametrize(
    ("per", "rate", "expected"),
    [("day", 24, 24), ("hour", 0.5, 12), ("minute", 0.1, 144)],
)
def test_a_rate(per, rate, expected):
    timeline = _timeline(Volume(10, DAY, rate, per))
    found = _rows(timeline, *(START + n * DAY for n in range(4)))
    assert found == [10 + n * expected for n in range(4)]


def test_a_poisson_rate_changes_from_one_hour_to_the_next():
    timeline = _timeline(Volume(0, DAY, 800, "hour", poisson=True))
    counts = np.diff(_rows(timeline, *(START + n * HOUR for n in range(24 * 7))))
    assert counts.mean() == pytest.approx(800, rel=0.02)
    assert 15 < counts.std() < 45


@pytest.mark.parametrize("rate", [3, 5000])
def test_every_row_is_in_one_interval_whatever_their_length(rate):
    timeline = _timeline(Volume(50, 30 * DAY, rate, "day"))
    total = _rows(timeline, START + 7 * DAY)[0]
    rows = np.arange(1, total + 1)
    created = timeline.created(rows)
    assert (np.diff(created) >= 0).all()
    for length in (7 * DAY, DAY, 5 * HOUR):
        bounds = [START + n * length for n in range(7 * DAY // length + 1)]
        ends = _rows(timeline, *bounds)
        for moment, end in zip(bounds, ends, strict=True):
            assert int((created < microseconds(moment)).sum()) == end


def test_the_rows_do_not_depend_on_the_last_interval():
    volume = Volume(50, 30 * DAY, 100, "hour", poisson=True)
    rows = np.arange(1, 2000)
    short, long = _timeline(volume, 1), _timeline(volume, 7)
    assert (short.created(rows) == long.created(rows)).all()


def test_the_seasonality_moves_the_rows_and_keeps_the_mean():
    # Everything on Mondays, from 08:00 to 08:59 in São Paulo (11:00 UTC).
    hours = tuple(float(hour == 8) for hour in range(24))
    volume = Volume(0, DAY, 70, "day", False, hours, (1.0, 0, 0, 0, 0, 0, 0))
    timeline = _timeline(volume, 14, timezone="America/Sao_Paulo")
    monday = dt.datetime(2026, 1, 5, 11, tzinfo=dt.UTC)
    assert _rows(timeline, monday, monday + HOUR) == [0, 490]
    assert _rows(timeline, START + 14 * DAY) == [980]


def test_a_table_without_a_rate_or_before_its_start():
    timeline = Timeline(
        Volume(5, DAY, 10, "day"), 42, "t", microseconds(START), microseconds(START)
    )
    assert _rows(timeline, START + 9 * DAY) == [5]
