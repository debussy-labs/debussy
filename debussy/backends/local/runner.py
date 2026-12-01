"""Run a ``Plan`` in-process: one task after the other, stopping at the first
failure."""

import json
import logging
import time
import traceback
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

from debussy.backends.local.actions import actions
from debussy.backends.local.plan import Plan, PlannedTask
from debussy.backends.local.validate import Problem, validate_plan
from debussy.core.tasks import ActionRegistry, RunContext

log = logging.getLogger("debussy.run")


class TaskState(str, Enum):
    SUCCESS = "success"
    FAILED = "failed"
    #: Not run, because an upstream task failed.
    UPSTREAM_FAILED = "upstream_failed"
    #: Not run, because the run stopped after a failure elsewhere.
    NOT_RUN = "not_run"


class PlanNotRunnable(Exception):
    """The local backend cannot run the plan; ``problems`` says why."""

    def __init__(self, dag_id: str, problems: List[Problem]) -> None:
        self.problems = problems
        lines = "\n".join(f"  {problem}" for problem in problems)
        super().__init__(f"The local backend cannot run {dag_id!r}:\n{lines}")


@dataclass
class TaskRun:
    """What happened to one task."""

    task_id: str
    state: TaskState
    attempts: int = 0
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None
    #: The task's return value, when it succeeded.
    result: Any = None
    error: Optional[str] = None

    @property
    def duration(self) -> Optional[float]:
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
        }


@dataclass
class RunResult:
    """The outcome of a run, written as the JSON run summary."""

    dag_id: str
    run_id: str
    context: RunContext
    tasks: List[TaskRun] = field(default_factory=list)
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None

    @property
    def succeeded(self) -> bool:
        return all(task.state is TaskState.SUCCESS for task in self.tasks)

    @property
    def state(self) -> str:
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
            "started_at": _iso(self.started_at),
            "ended_at": _iso(self.ended_at),
            "tasks": [task.to_dict() for task in self.tasks],
        }

    def write(self, path: Union[str, Path]) -> Path:
        """Write the run summary as JSON to ``path`` and return it."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(self.to_dict(), indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        return path


def run_plan(
    plan: Plan,
    context: RunContext,
    *,
    registry: Optional[ActionRegistry] = None,
    retry_delay: float = 0.0,
) -> RunResult:
    """Run every task of ``plan`` in topological order and return what
    happened.

    A task is called with its params, the templated ones rendered with
    ``context``. Its return value is passed on to later tasks:
    ``ti.xcom_pull(task_ids="<task id>")`` reads it by task id, and
    ``task_result('<name>')`` (see ``result_of``) by its name within the motif.
    A failed task is run again ``retries`` times. After the first failure no
    other task runs, except the ``always_run`` ones (for example, cleanup).

    Raises ``PlanNotRunnable`` before running anything if the local backend
    cannot run some task (see ``validate_plan``).
    """
    registry = actions if registry is None else registry
    problems = validate_plan(plan, registry)
    if problems:
        raise PlanNotRunnable(plan.dag_id, problems)

    context = replace(context, dag_id=context.dag_id or plan.dag_id)
    run_id = context.run_id or f"local__{context.run_start.isoformat()}"
    context = replace(context, run_id=run_id)
    run = RunResult(plan.dag_id, run_id, context, started_at=_now())
    states: Dict[str, TaskState] = {}
    results: Dict[str, Any] = dict(context.results)
    failed = False

    log.info("run started dag_id=%s run_id=%s", plan.dag_id, run_id)
    for task in plan.topological_order():
        if not task.spec.always_run and (
            failed or any(states[up] is not TaskState.SUCCESS for up in task.upstream)
        ):
            state = (
                TaskState.UPSTREAM_FAILED
                if any(states[up] is not TaskState.SUCCESS for up in task.upstream)
                else TaskState.NOT_RUN
            )
            states[task.id] = state
            run.tasks.append(TaskRun(task.id, state))
            log.info("task skipped task_id=%s state=%s", task.id, state.value)
            continue

        task_run = _run_task(task, context, results, registry, retry_delay)
        states[task.id] = task_run.state
        run.tasks.append(task_run)
        if task_run.state is TaskState.SUCCESS:
            results[task.id] = task_run.result
        else:
            failed = True

    run.ended_at = _now()
    log.info(
        "run finished dag_id=%s run_id=%s state=%s", plan.dag_id, run_id, run.state
    )
    return run


def _task_context(
    task: PlannedTask, context: RunContext, results: Dict[str, Any]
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
    context: RunContext,
    results: Dict[str, Any],
    registry: ActionRegistry,
    retry_delay: float,
) -> TaskRun:
    spec = task.spec
    implementation = registry.resolve_spec(spec)
    task_run = TaskRun(task.id, TaskState.FAILED, started_at=_now())
    max_attempts = 1 + (spec.retries or 0)
    while task_run.attempts < max_attempts:
        task_run.attempts += 1
        log.info("task started task_id=%s attempt=%d", task.id, task_run.attempts)
        try:
            params = spec.render_params(_task_context(task, context, results))
            task_run.result = implementation(**params)
        except Exception as error:  # a task may raise anything
            task_run.error = "".join(
                traceback.format_exception_only(type(error), error)
            ).strip()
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
        task_run.state = TaskState.SUCCESS
        task_run.error = None
        break
    task_run.ended_at = _now()
    log.info(
        "task finished task_id=%s state=%s attempts=%d duration=%.3fs",
        task.id,
        task_run.state.value,
        task_run.attempts,
        task_run.duration,
    )
    return task_run


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(value: Optional[datetime]) -> Optional[str]:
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
