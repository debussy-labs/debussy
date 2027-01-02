"""Schedules, in words and as cron expressions, without Qt."""

import datetime as dt
from collections.abc import Iterator
from dataclasses import dataclass
from enum import StrEnum

NONE = "none"
PRESETS = {
    "@hourly": "0 * * * *",
    "@daily": "0 0 * * *",
    "@weekly": "0 0 * * 0",
    "@monthly": "0 0 1 * *",
    "@yearly": "0 0 1 1 *",
}
_WEEKDAYS = ("sun", "mon", "tue", "wed", "thu", "fri", "sat")
_MONTHS = (
    *("jan", "feb", "mar", "apr", "may", "jun"),
    *("jul", "aug", "sep", "oct", "nov", "dec"),
)
#: Each field: its name, its first and last values, and the names of its values.
_FIELDS = (
    ("minute", 0, 59, {}),
    ("hour", 0, 23, {}),
    ("day of the month", 1, 31, {}),
    ("month", 1, 12, {name: n for n, name in enumerate(_MONTHS, start=1)}),
    ("day of the week", 0, 7, {name: n for n, name in enumerate(_WEEKDAYS)}),
)
#: The 29th of February comes back in eight years at the most.
_DAYS_AHEAD = 8 * 366


class Every(StrEnum):
    """How often a pipeline runs, as the window asks it."""

    NEVER = "Only when I run it"
    HOUR = "Every hour"
    DAY = "Every day"
    WEEK = "Every week"
    MONTH = "Every month"
    CUSTOM = "Cron expression"


@dataclass(frozen=True)
class Schedule:
    """A schedule by its parts. Each ``every`` uses only some of them."""

    every: Every = Every.DAY
    minute: int = 0
    hour: int = 0
    #: Sunday is 0.
    weekdays: tuple[int, ...] = (1,)
    day: int = 1

    def expression(self) -> str:
        """The cron expression, or the preset that says the same."""
        week = ",".join(str(day) for day in sorted(self.weekdays)) or "*"
        found = {
            Every.NEVER: NONE,
            Every.HOUR: f"{self.minute} * * * *",
            Every.DAY: f"{self.minute} {self.hour} * * *",
            Every.WEEK: f"{self.minute} {self.hour} * * {week}",
            Every.MONTH: f"{self.minute} {self.hour} {self.day} * *",
        }[self.every]
        names = {cron: name for name, cron in PRESETS.items()}
        return names.get(found, found)


def _values(text: str, field: int) -> set[int]:
    """The values of a field of a cron expression."""
    name, first, last, names = _FIELDS[field]
    found: set[int] = set()
    for part in text.lower().split(","):
        span, _, step = part.partition("/")
        low, _, high = span.partition("-")
        try:
            if span == "*":
                start, end = first, last
            else:
                start = names[low] if low in names else int(low)
                end = names[high] if high in names else int(high or start)
                if step and not high:  # 5/15 is from 5 on, each 15
                    end = last
            every = int(step) if step else 1
        except ValueError:
            every = 0
        if every < 1 or not first <= start <= end <= last:
            raise ValueError(f"{part!r} is not valid as the {name}")
        found.update(range(start, end + 1, every))
    return found


def _fields(expression: str) -> list[str]:
    fields = PRESETS.get(expression, expression).split()
    if len(fields) != len(_FIELDS):
        raise ValueError(
            "A cron expression has 5 fields: minute, hour, day of the month, month and "
            "day of the week"
        )
    return fields


def read(expression: str) -> Schedule | None:
    """The parts of ``expression``, or ``None`` when it needs the cron fields."""
    if expression == NONE:
        return Schedule(Every.NEVER)
    fields = _fields(expression)
    minutes, hours, days, _, week = (
        _values(text, position) for position, text in enumerate(fields)
    )
    free = tuple(text == "*" for text in fields)
    if len(minutes) != 1 or not free[3]:
        return None
    (minute,) = minutes
    if all(free[1:]):
        return Schedule(Every.HOUR, minute)
    if len(hours) != 1:
        return None
    (hour,) = hours
    if free[2] and free[4]:
        return Schedule(Every.DAY, minute, hour)
    if free[2]:
        weekdays = tuple(sorted({day % 7 for day in week}))
        return Schedule(Every.WEEK, minute, hour, weekdays)
    if free[4] and len(days) == 1:
        return Schedule(Every.MONTH, minute, hour, day=min(days))
    return None


def next_runs(expression: str, after: dt.datetime) -> Iterator[dt.datetime]:
    """The times of ``expression`` after ``after``, in order."""
    fields = _fields(expression)
    minutes, hours, days, months, week = (
        _values(text, position) for position, text in enumerate(fields)
    )
    weekdays = {day % 7 for day in week}
    # As cron does: with both days given, either of them is enough.
    either = not (fields[2].startswith("*") or fields[4].startswith("*"))
    midnight = after.replace(hour=0, minute=0, second=0, microsecond=0)
    for ahead in range(_DAYS_AHEAD):
        day = midnight + dt.timedelta(days=ahead)
        by_day, by_week = day.day in days, day.isoweekday() % 7 in weekdays
        chosen = by_day or by_week if either else by_day and by_week
        if day.month not in months or not chosen:
            continue
        for hour in sorted(hours):
            for minute in sorted(minutes):
                time = day.replace(hour=hour, minute=minute)
                if time > after:
                    yield time
