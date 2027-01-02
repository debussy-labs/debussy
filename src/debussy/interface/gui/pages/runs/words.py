"""Dates, times and states, as the page of the runs says them."""

import datetime as dt

from debussy.application.history import movements, stopped_at
from debussy.interface.gui.drawing.flow import movement_title, step_title
from debussy.orchestrator.local import RunResult, TaskRun

#: State of a run -> what the page says.
STATES = {
    "success": "Worked",
    "failed": "Failed",
    "cancelled": "Cancelled",
    "running": "Not finished",
}
#: The seconds between two marks of a scale.
_SCALES = (
    *(0.1, 0.2, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600),
    *(1200, 1800, 3600, 7200, 14400, 43200, 86400),
)
_MINUTE, _HOUR = 60, 3600
_LEAST, _SHORT = 0.1, 10


def duration(seconds: float) -> str:
    """Such as ``< 0.1 s``, ``0.4 s``, ``41 s``, ``2 min 14 s`` or ``1 h 05 min``."""
    if seconds < _LEAST:
        return f"< {_LEAST} s"
    if seconds < _SHORT:
        return f"{seconds:.1f} s"
    whole = round(seconds)
    if whole < _MINUTE:
        return f"{whole} s"
    if whole < _HOUR:
        return f"{whole // _MINUTE} min {whole % _MINUTE:02} s"
    return f"{whole // _HOUR} h {whole % _HOUR // _MINUTE:02} min"


def moment(when: dt.datetime, now: dt.datetime | None = None) -> str:
    """The day and the time on this machine, such as ``Today, 13:20``."""
    when = when.astimezone()
    today = (now or dt.datetime.now(dt.UTC)).astimezone().date()
    days = (today - when.date()).days
    day = {0: "Today", 1: "Yesterday"}.get(days)
    if day is None:
        year = f" {when.year}" if when.year != today.year else ""
        day = f"{when.day} {when:%b}{year}"
    return f"{day}, {when:%H:%M}"


def count(number: int | None) -> str:
    return "" if number is None else f"{number:,}"


def seconds_of(result: RunResult, now: dt.datetime | None = None) -> float:
    """How long the run took, or has taken."""
    if result.started_at is None:
        return 0.0
    end = result.ended_at or now or dt.datetime.now(dt.UTC)
    return (end - result.started_at).total_seconds()


def rows_written(result: RunResult) -> int | None:
    found = [movement.rows_written for movement in movements(result)]
    known = [rows for rows in found if rows is not None]
    return sum(known) if known else None


def rows_read(result: RunResult) -> int | None:
    found = [movement.rows_read for movement in movements(result)]
    known = [rows for rows in found if rows is not None]
    return sum(known) if known else None


def place(task: TaskRun) -> str:
    """Where a task is, such as ``orders: Load the raw table``."""
    movement, _, rest = task.task_id.partition(".")
    if not rest:
        return movement
    return f"{movement_title(movement)}: {step_title(rest.split('.')[0])}"


def about(result: RunResult, live: bool = False) -> list[str]:
    """What the list says of a run, a line for each thing."""
    if live:
        lines = ["Running"]
    else:
        ended = result.ended_at is not None
        took = f" · {duration(seconds_of(result))}" if ended else ""
        lines = [f"{STATES[result.state]}{took}"]
    task, rows = stopped_at(result), rows_written(result)
    if task is not None:
        lines.append(f"at {place(task)}")
    elif rows is not None:
        lines.append(f"{count(rows)} rows")
    return lines


def scale(total: float, most: int = 8) -> list[tuple[float, str]]:
    """The marks of a scale of ``total`` seconds, from 0, each with its text."""
    step = next((s for s in _SCALES if total / s < most), _SCALES[-1])
    marks = [step * n for n in range(int(total / step) + 1)]
    return [(at, f"{at:.1f} s" if step < 1 else _clock(at)) for at in marks]


def _clock(seconds: float) -> str:
    """Such as ``1:20`` or ``1:00:00``."""
    hours, rest = divmod(int(seconds), _HOUR)
    minutes, left = divmod(rest, _MINUTE)
    return f"{hours}:{minutes:02}:{left:02}" if hours else f"{minutes}:{left:02}"
