"""The schedules of the desktop app, without Qt."""

import datetime as dt
from itertools import islice

import pytest

from debussy.application.new.pipeline import check_schedule
from debussy.interface.gui.schedule.cron import (
    PRESETS,
    Every,
    Schedule,
    next_runs,
    read,
)

#: A Saturday.
NOW = dt.datetime(2026, 8, 1, 12, 15, 30, tzinfo=dt.UTC)


@pytest.mark.parametrize(
    ("schedule", "expression"),
    [
        (Schedule(Every.NEVER), "none"),
        (Schedule(Every.HOUR), "@hourly"),
        (Schedule(Every.HOUR, 5), "5 * * * *"),
        (Schedule(Every.DAY), "@daily"),
        (Schedule(Every.DAY, 30, 2), "30 2 * * *"),
        (Schedule(Every.WEEK, weekdays=(0,)), "@weekly"),
        (Schedule(Every.WEEK, 0, 6, (1, 5)), "0 6 * * 1,5"),
        (Schedule(Every.MONTH), "@monthly"),
        (Schedule(Every.MONTH, 0, 1, day=15), "0 1 15 * *"),
    ],
)
def test_a_schedule_and_its_expression(schedule, expression):
    assert schedule.expression() == expression
    assert read(expression).expression() == expression


@pytest.mark.parametrize(
    "expression",
    ["*/10 * * * *", "0 8,18 * * *", "0 0 1 1 *", "0 0 1,15 * *", "0 0 1 * 1"],
)
def test_an_expression_that_needs_the_cron_fields(expression):
    assert read(expression) is None


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("@hourly", ["08-01 13:00", "08-01 14:00"]),
        ("20/20 * * * *", ["08-01 12:20", "08-01 12:40"]),
        ("0 9-17/4 * * mon-fri", ["08-03 09:00", "08-03 13:00"]),
        ("0 0 * * 7", ["08-02 00:00", "08-09 00:00"]),
        ("0 0 31 * *", ["08-31 00:00", "10-31 00:00"]),
        # With both days, either of them is enough.
        ("0 0 5 * 1", ["08-03 00:00", "08-05 00:00"]),
        ("0 0 1 oct,nov *", ["10-01 00:00", "11-01 00:00"]),
    ],
)
def test_the_next_runs(expression, expected):
    runs = islice(next_runs(expression, NOW), 2)
    assert [f"{run:%m-%d %H:%M}" for run in runs] == expected


def test_a_leap_day_comes_back():
    assert [run.year for run in next_runs("0 0 29 2 *", NOW)] == [2028, 2032]


@pytest.mark.parametrize(
    "expression",
    ["", "* * * *", "@often", "60 * * * *", "a * * * *", "*/0 * * * *", "5-1 * * * *"],
)
def test_an_expression_that_is_wrong(expression):
    with pytest.raises(ValueError, match=r"5 fields|as the minute"):
        read(expression)


def test_the_presets_are_the_ones_of_a_new_pipeline():
    for preset in PRESETS:
        check_schedule(preset)
