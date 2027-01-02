"""Run a ``Plan`` in-process.

It runs one task after the other, stopping at the first failure.
"""

import inspect
import json
import logging
import os
import time
import traceback
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from debussy.core.config.environment import NAME_VARIABLE
from debussy.core.contracts.tasks import ActionRegistry, RunContext
from debussy.orchestrator.local.actions import actions
from debussy.orchestrator.local.plan import Plan, PlannedTask
from debussy.orchestrator.local.validate import Problem, validate_plan
from debussy.registry.providers import missing_extra

log = logging.getLogger("debussy.run")


class TaskState(StrEnum):
    #: In a summary that has no end, the process of the run ended first.
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    #: The run was cancelled while it ran.
    CANCELLED = "cancelled"
    #: Not run, because an upstream task failed.
    UPSTREAM_FAILED = "upstream_failed"
    #: Not run, because the run stopped after a failure elsewhere.
    NOT_RUN = "not_run"
    #: Not selected by a partial run.
    SKIPPED = "skipped"


#: States that let downstream tasks run.
_DONE = (TaskState.SUCCESS, TaskState.SKIPPED)


class PlanNotRunnable(Exception):
    """The local orchestrator cannot run the plan; ``problems`` says why."""

    def __init__(self, dag_id: str, problems: list[Problem]) -> None:
        self.problems = problems
        lines = "\n".join(f"  {problem}" for problem in problems)
        super().__init__(f"The local orchestrator cannot run {dag_id!r}:\n{lines}")


@dataclass
class TaskRun:
    """What happened to one task."""

    task_id: str
    state: TaskState
    attempts: int = 0
    started_at: datetime | None = None
    ended_at: datetime | None = None
    #: The task's return value, when it succeeded.
    result: Any = None
    error: str | None = None
    #: What it does, such as ``warehouse.load``, when it is a named action.
    action: str | None = None

    @property
    def duration(self) -> float | None:
        if self.started_at is None or self.ended_at is None:
            return None
        return (self.ended_at - self.started_at).total_seconds()

    def to_dict(self) -> dict:
        return {
            "task_id": self.task_id,
            "state": self.state.value,
            "attempts": self.attempts,
            "started_at": _iso(self.started_at),
            "ended_at": _iso(self.ended_at),
            "duration_seconds": self.duration,
            "result": _json_safe(self.result),
            "error": self.error,
            "action": self.action,
        }


#: What a run tells of a task: its id, and ``None`` when it starts, else what happened.
TaskListener = Callable[[str, TaskRun | None], None]


@dataclass
class RunResult:
    """The outcome of a run, written as the JSON run summary.

    While it runs, the tasks that it did not get to are ``not_run``.
    """

    dag_id: str
    run_id: str
    context: RunContext
    tasks: list[TaskRun] = field(default_factory=list)
    started_at: datetime | None = None
    ended_at: datetime | None = None
    cancelled: bool = False
    #: Whether it left the cloud out. ``None`` in an older summary, which does not say.
    local: bool | None = None

    @property
    def succeeded(self) -> bool:
        """No task failed or was left out by a failure.

        Tasks a partial run did not select do not count.
        """
        return not self.cancelled and all(task.state in _DONE for task in self.tasks)

    @property
    def state(self) -> str:
        if self.cancelled:
            return "cancelled"
        if self.ended_at is None:
            return "running"
        return "success" if self.succeeded else "failed"

    def task(self, task_id: str) -> TaskRun:
        for task in self.tasks:
            if task.task_id == task_id:
                return task
        raise KeyError(task_id)

    def to_dict(self) -> dict:
        context = self.context
        return {
            "dag_id": self.dag_id,
            "run_id": self.run_id,
            "state": self.state,
            "logical_date": _iso(context.logical_date),
            "data_interval_start": _iso(context.data_interval_start),
            "data_interval_end": _iso(context.data_interval_end),
            "run_start": _iso(context.run_start),
            "params": _json_safe(dict(context.params)),
            "local": self.local,
            "started_at": _iso(self.started_at),
            "ended_at": _iso(self.ended_at),
            "tasks": [task.to_dict() for task in self.tasks],
        }

    @classmethod
    def from_dict(cls, data: dict) -> "RunResult":
        """Read back what ``to_dict`` wrote."""
        context = RunContext(
            logical_date=datetime.fromisoformat(data["logical_date"]),
            data_interval_start=_parse(data.get("data_interval_start")),
            data_interval_end=_parse(data.get("data_interval_end")),
            run_start=_parse(data.get("run_start")),
            run_id=data["run_id"],
            dag_id=data["dag_id"],
            params=data.get("params") or {},
        )
        tasks = [
            TaskRun(
                task_id=task["task_id"],
                state=TaskState(task["state"]),
                attempts=task.get("attempts", 0),
                started_at=_parse(task.get("started_at")),
                ended_at=_parse(task.get("ended_at")),
                result=task.get("result"),
                error=task.get("error"),
                action=task.get("action"),
            )
            for task in data.get("tasks", [])
        ]
        return cls(
            data["dag_id"],
            data["run_id"],
            context,
            tasks,
            started_at=_parse(data.get("started_at")),
            ended_at=_parse(data.get("ended_at")),
            cancelled=data.get("state") == "cancelled",
            local=data.get("local"),
        )

    @classmethod
    def read(cls, path: str | Path) -> "RunResult":
        """Read a run summary written by ``write``."""
        return cls.from_dict(json.loads(Path(path).read_text(encoding="utf-8")))

    def write(self, path: str | Path) -> Path:
        """Write the run summary as JSON to ``path`` and return it.

        The file is whole at any moment, for who reads it while the run goes on.
        """
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        text = json.dumps(self.to_dict(), indent=2, ensure_ascii=False) + "\n"
        if path.exists() and not path.is_file():  # such as /dev/null
            path.write_text(text, encoding="utf-8")
            return path
        new = path.with_name(f"{path.name}.new")
        new.write_text(text, encoding="utf-8")
        try:
            new.replace(path)
        except PermissionError:  # on Windows, while another program reads it
            path.write_text(text, encoding="utf-8")
            new.unlink()
        return path


def local_run_id(context: RunContext) -> str:
    """The id of a run that got none."""
    return f"local__{(context.run_start or context.logical_date).isoformat()}"


def run_plan(
    plan: Plan,
    context: RunContext,
    *,
    registry: ActionRegistry | None = None,
    retry_delay: float = 0.0,
    select: Iterable[str] | None = None,
    previous: RunResult | None = None,
    on_task: TaskListener | None = None,
    save: Callable[[RunResult], object] | None = None,
) -> RunResult:
    """Run every task of ``plan`` in topological order and return what happened.

    A task is called with its params, the templated ones rendered with
    ``context``, plus ``run_context`` if its callable has that parameter. Its return value is passed on to later tasks:
    ``ti.xcom_pull(task_ids="<task id>")`` reads it by task id, and
    ``task_result('<name>')`` (see ``result_of``) by its name within the motif.
    A failed task is run again ``retries`` times (its own, else the pipeline's
    ``pipeline.retries``). After the first failure no
    other task runs, except the ``always_run`` ones (for example, cleanup).

    A partial run (``select``, task ids) runs only those tasks. The others
    are ``skipped`` and do not hold back the selected ones. With ``previous``,
    an earlier run of the same pipeline, the tasks not selected keep their
    earlier state and result, so the selected ones read the results they
    produced. Pass the earlier run's context too, so templates see the same
    dates, including ``dag_run.start_date``.

    ``on_task`` is called when each task starts, with its id and ``None``, and when it
    ends, with its id and its ``TaskRun``. ``save`` is called with the run so far when it
    starts, when each task starts and ends, and at the end.

    A run that Ctrl-C stops is ``cancelled``: it is saved, and the ``KeyboardInterrupt``
    goes on.

    Raises ``PlanNotRunnable`` before running anything if the local orchestrator
    cannot run some selected task (see ``validate_plan``).
    """
    registry = actions if registry is None else registry
    selected = set(plan.tasks) if select is None else set(select)
    unknown = selected - plan.tasks.keys()
    if unknown:
        raise ValueError(f"Unknown task ids for {plan.dag_id!r}: {sorted(unknown)}")
    earlier = {task.task_id: task for task in previous.tasks} if previous else {}
    problems = validate_plan(plan, registry, task_ids=selected)
    if problems:
        raise PlanNotRunnable(plan.dag_id, problems)

    context = replace(context, dag_id=context.dag_id or plan.dag_id)
    run_id = context.run_id or local_run_id(context)
    context = replace(context, run_id=run_id)
    order = plan.topological_order()
    run = RunResult(plan.dag_id, run_id, context, started_at=_now())
    run.tasks = [
        TaskRun(task.id, TaskState.NOT_RUN, action=_action(task))
        if task.id in selected
        else earlier.get(task.id) or TaskRun(task.id, TaskState.SKIPPED)
        for task in order
    ]
    save = save or (lambda run: None)
    save(run)

    log.info(
        "run started environment=%s dag_id=%s run_id=%s",
        os.environ.get(NAME_VARIABLE, "-"),
        plan.dag_id,
        run_id,
    )
    try:
        _run_tasks(run, order, selected, registry, retry_delay, plan, on_task, save)
    except KeyboardInterrupt:
        run.cancelled = True
        for task_run in run.tasks:
            if task_run.state is TaskState.RUNNING:
                task_run.state, task_run.ended_at = TaskState.CANCELLED, _now()
        raise
    finally:
        run.ended_at = _now()
        save(run)
        log.info(
            "run finished dag_id=%s run_id=%s state=%s", plan.dag_id, run_id, run.state
        )
    return run


def _action(task: PlannedTask) -> str | None:
    action = task.spec.action
    return action if isinstance(action, str) else None


def _run_tasks(
    run: RunResult,
    order: list[PlannedTask],
    selected: set[str],
    registry: ActionRegistry,
    retry_delay: float,
    plan: Plan,
    on_task: TaskListener | None,
    save: Callable[[RunResult], object],
) -> None:
    """Run the tasks in ``order``, each into its place in ``run.tasks``."""
    report = on_task or (lambda task_id, task_run: None)
    states: dict[str, TaskState] = {}
    results: dict[str, Any] = dict(run.context.results)
    failed = False
    for task, task_run in zip(order, run.tasks, strict=True):
        if task.id not in selected:
            states[task.id] = task_run.state
            report(task.id, task_run)
            if task_run.state is TaskState.SUCCESS:
                results[task.id] = task_run.result
            continue
        upstream_failed = any(states[up] not in _DONE for up in task.upstream)
        if not task.spec.always_run and (failed or upstream_failed):
            if upstream_failed:
                task_run.state = TaskState.UPSTREAM_FAILED
            states[task.id] = task_run.state
            report(task.id, task_run)
            log.info("task skipped task_id=%s state=%s", task.id, task_run.state.value)
            continue

        task_run.state, task_run.started_at = TaskState.RUNNING, _now()
        save(run)
        report(task.id, None)
        _run_task(
            task,
            task_run,
            run.context,
            results,
            registry,
            retry_delay,
            plan.dag_kwargs.get("retries"),
        )
        states[task.id] = task_run.state
        save(run)
        report(task.id, task_run)
        if task_run.state is TaskState.SUCCESS:
            results[task.id] = task_run.result
        else:
            failed = True


def _task_context(
    task: PlannedTask, context: RunContext, results: dict[str, Any]
) -> RunContext:
    # Results by task id for ti.xcom_pull, and by name within the motif for
    # task_result(), which wins for the motif's own names.
    scoped = dict(results)
    for name, task_id in task.motif_tasks.items():
        if task_id in results:
            scoped[name] = results[task_id]
    return replace(context, results=scoped)


def _run_task(
    task: PlannedTask,
    task_run: TaskRun,
    context: RunContext,
    results: dict[str, Any],
    registry: ActionRegistry,
    retry_delay: float,
    default_retries: int | None = None,
) -> None:
    """Run ``task``, and write in ``task_run`` what happened."""
    spec = task.spec
    implementation = registry.resolve_spec(spec)
    state = TaskState.FAILED
    retries = spec.retries if spec.retries is not None else default_retries
    max_attempts = 1 + (retries or 0)
    while task_run.attempts < max_attempts:
        task_run.attempts += 1
        log.info("task started task_id=%s attempt=%d", task.id, task_run.attempts)
        try:
            task_context = _task_context(task, context, results)
            params = spec.render_params(task_context)
            if _wants_context(implementation):
                params["run_context"] = task_context
            task_run.result = implementation(**params)
        except Exception as error:  # a task may raise anything
            task_run.error = (
                missing_extra(error)
                or "".join(traceback.format_exception_only(type(error), error)).strip()
            )
            log.error(
                "task failed task_id=%s attempt=%d error=%s",
                task.id,
                task_run.attempts,
                task_run.error,
                exc_info=True,
            )
            if task_run.attempts < max_attempts and retry_delay:
                time.sleep(retry_delay)
            continue
        state = TaskState.SUCCESS
        task_run.error = None
        break
    task_run.state, task_run.ended_at = state, _now()
    log.info(
        "task finished task_id=%s state=%s attempts=%d duration=%.3fs",
        task.id,
        task_run.state.value,
        task_run.attempts,
        task_run.duration,
    )


def _wants_context(implementation) -> bool:
    """Whether a callable takes a ``run_context`` parameter."""
    try:
        return "run_context" in inspect.signature(implementation).parameters
    except (TypeError, ValueError):  # some builtins have no signature
        return False


def _now() -> datetime:
    return datetime.now(UTC)


def _parse(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _json_safe(value: Any) -> Any:
    """``value`` if JSON can hold it, else its ``repr``."""
    try:
        json.dumps(value)
        return value
    except (TypeError, ValueError):
        if isinstance(value, dict):
            return {str(key): _json_safe(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [_json_safe(item) for item in value]
        if isinstance(value, datetime):
            return value.isoformat()
        return repr(value)
