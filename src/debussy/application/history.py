"""The runs that a project keeps: what each one did, and its log."""

import os
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from debussy.application.runs import log_of
from debussy.core.contracts.actions import rdbms, storage, synthetic, warehouse
from debussy.core.local import DEFAULT_LOCAL_HOME, LOCAL_HOME_VARIABLE
from debussy.orchestrator.local import RunResult, TaskRun, TaskState

#: The newest ones, since each is a file to read.
MOST_RUNS = 100

_READS = (rdbms.TO_STORAGE,)
#: The actions that write rows, the ones nearest to the destination first: a reverse ETL
#: writes the same rows in a table of the warehouse, and maybe in one of staging, before.
_WRITES = (
    (rdbms.MERGE,),
    (storage.TO_RDBMS,),
    (synthetic.GENERATE,),
    (warehouse.LOAD, warehouse.QUERY),
)
#: The phrases that only mark the start and the end of a movement.
_MARKS = ("StartPhrase", "EndPhrase")


@dataclass(frozen=True)
class SavedRun:
    """A run, from the files that it left."""

    summary: Path
    result: RunResult

    def log(self) -> str | None:
        """The text of its log, or ``None`` when it has none."""
        try:
            return log_of(self.summary).read_text(encoding="utf-8", errors="replace")
        except OSError:
            return None


@dataclass
class Step:
    """A phrase of a movement, with its tasks."""

    name: str
    tasks: list[TaskRun] = field(default_factory=list)

    @property
    def started_at(self) -> datetime | None:
        return min((t.started_at for t in self.tasks if t.started_at), default=None)

    @property
    def ended_at(self) -> datetime | None:
        """When its last task ended, or ``None`` while one runs."""
        if any(t.started_at and not t.ended_at for t in self.tasks):
            return None
        return max((t.ended_at for t in self.tasks if t.ended_at), default=None)

    @property
    def seconds(self) -> float:
        return sum(task.duration or 0.0 for task in self.tasks)

    @property
    def rows_read(self) -> int | None:
        return _rows(self.tasks, _READS)

    @property
    def rows_written(self) -> int | None:
        for actions in _WRITES:
            rows = _rows(self.tasks, actions)
            if rows is not None:
                return rows
        return None


@dataclass
class Movement(Step):
    """What a run did for a movement, which is mostly a table."""

    steps: list[Step] = field(default_factory=list)


def _rows(tasks: Sequence[TaskRun], actions: Collection[str]) -> int | None:
    """The rows of the tasks that do one of ``actions``, or ``None`` if none says."""
    found = [_count(task.result) for task in tasks if _action(task) in actions]
    known = [count for count in found if count is not None]
    return sum(known) if known else None


def _action(task: TaskRun) -> str | None:
    """What the task does. An older summary does not say, but its result shows it."""
    if task.action is not None:
        return task.action
    if isinstance(task.result, dict) and "rows" in task.result:
        if "path" in task.result:
            return rdbms.TO_STORAGE
        return storage.TO_RDBMS if "files" in task.result else rdbms.MERGE
    return warehouse.LOAD if _count(task.result) is not None else None


def _count(result: object) -> int | None:
    """The rows that a task says: a number, as text too, or the ones of its parts."""
    if isinstance(result, dict):
        if "rows" in result:
            return _count(result["rows"])
        parts = [result.get(name) for name in ("created", "updated", "deleted")]
        numbers = [part for part in parts if isinstance(part, int)]
        return sum(numbers) if numbers else None
    if isinstance(result, str) and result.isdecimal():
        return int(result)
    return result if type(result) is int else None


def movements(result: RunResult) -> list[Movement]:
    """What the run did, by movement and step, without the ones that do nothing."""
    found: dict[str, Movement] = {}
    steps: dict[str, Step] = {}
    for task in result.tasks:
        path = task.task_id.split(".")
        name = path[0] if len(path) > 1 else result.dag_id
        movement = found.setdefault(name, Movement(name))
        movement.tasks.append(task)
        step = path[1] if len(path) > 1 else path[0]
        if step in _MARKS:
            continue
        key = f"{name}.{step}"
        if key not in steps:
            steps[key] = Step(step)
            movement.steps.append(steps[key])
        steps[key].tasks.append(task)
    return list(found.values())


def runs_folder(project: Path) -> Path:
    """Where the runs of ``project`` leave their files."""
    home = os.environ.get(LOCAL_HOME_VARIABLE)
    return (Path(home).expanduser() if home else project / DEFAULT_LOCAL_HOME) / "runs"


def saved_runs(
    project: Path, workflows: Collection[str] | None = None
) -> list[SavedRun]:
    """The runs of the project, or only of ``workflows``, the newest first."""
    folder = runs_folder(project)
    names = ["*"] if workflows is None else workflows
    files = [file for name in names for file in folder.glob(f"{name}/*.json")]
    files.sort(key=lambda file: file.stat().st_mtime, reverse=True)
    found = [run for file in files[:MOST_RUNS] if (run := read_run(file))]
    return sorted(found, key=_start, reverse=True)


def _start(run: SavedRun) -> datetime:
    return run.result.started_at or datetime.min.replace(tzinfo=UTC)


def read_run(summary: Path) -> SavedRun | None:
    """The run of ``summary``, or ``None`` when the file is not one."""
    try:
        return SavedRun(summary, RunResult.read(summary))
    except (OSError, ValueError, KeyError, TypeError):
        return None


def stopped_at(result: RunResult) -> TaskRun | None:
    """The task where a run failed, was cancelled, or is."""
    states = (TaskState.FAILED, TaskState.CANCELLED, TaskState.RUNNING)
    return next((task for task in result.tasks if task.state in states), None)
