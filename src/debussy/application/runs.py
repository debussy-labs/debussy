"""Run a pipeline in this process, whole or in part, or continue an earlier run."""

import logging
import os
import re
from collections.abc import Generator, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path

from debussy.application.errors import ApplicationError, MovementNotChosen
from debussy.application.pipelines import build_plans
from debussy.core.contracts.tasks import RunContext
from debussy.core.local import local_runs, local_storage
from debussy.orchestrator.local import (
    Plan,
    PlanNotRunnable,
    RunResult,
    TaskListener,
    TaskRun,
    TaskState,
    local_run_id,
    run_plan,
)
from debussy.registry import providers
from debussy.routing import warehouse as warehouses

#: A line of the log of a run.
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"


@dataclass(frozen=True)
class RunRequest:
    """What to run, and how."""

    #: A pipeline YAML file, or ``file.py:name`` or ``module:name``.
    pipeline: str
    environment_file: str | None = None
    #: Of a pipeline built per movement, only this one.
    movement: str | None = None
    #: Now, without one.
    logical_date: datetime | None = None
    data_interval_start: datetime | None = None
    data_interval_end: datetime | None = None
    params: Mapping[str, object] = field(default_factory=dict)
    run_id: str | None = None
    #: Where to write the summary, instead of the local home.
    summary: str | None = None
    #: The tasks to run, and the tasks to run with every one after them: ids or patterns.
    only: tuple[str, ...] = ()
    from_tasks: tuple[str, ...] = ()
    #: The summary of the run to continue.
    resume: str | None = None
    retry_delay: float = 0.0
    storage_root: str | None = None
    warehouse: str | None = None
    #: Without a cloud: the storage and the warehouse of the local home, unless given.
    local: bool = False


@dataclass(frozen=True)
class RunOutcome:
    """What came of one plan: the pipeline's, or one movement's."""

    id: str
    #: ``None`` when nothing ran.
    result: RunResult | None = None
    summary: Path | None = None
    #: The tasks of this run that failed.
    failed: list[TaskRun] = field(default_factory=list)
    #: Why the plan cannot run, or ``None``. Without a result and this, there was
    #: nothing to run.
    not_runnable: str | None = None
    #: The file with the log.
    log: Path | None = None

    @property
    def ok(self) -> bool:
        if self.result is not None:
            return self.result.succeeded
        return self.not_runnable is None


def run(
    request: RunRequest, on_task: TaskListener | None = None
) -> Iterator[RunOutcome]:
    """Run the pipeline: one outcome, or one per movement of a split pipeline.

    Each plan runs when the iterator gets to it, and one that fails does not stop the
    next ones. ``on_task`` is told of each task, as ``run_plan`` says.
    """
    _use_data(request)
    plans = build_plans(request.pipeline, request.environment_file, request.movement)
    # Before any task writes a file: without a warehouse, the run uses DuckDB
    # and, unless one is set, the local storage folder.
    warehouses.use_local_defaults()
    previous = _previous(request)
    if previous is not None and len(plans) > 1:
        # A summary belongs to one movement's plan: resume that one.
        plans = [plan for plan in plans if plan.dag_id == previous.dag_id] or plans
    if len(plans) > 1 and (request.only or request.from_tasks or request.summary):
        raise MovementNotChosen(
            "This pipeline builds one workflow per movement "
            "(pipeline.split_by_movement: true), and the tasks and the summary are of one"
        )
    for plan in plans:
        yield _run_one(request, plan, previous, on_task)


def _use_data(request: RunRequest) -> None:
    """Point this process at the storage and the warehouse of the request."""
    nocloud = providers.local()
    storage_root, warehouse = request.storage_root, request.warehouse
    if request.local:
        storage_root = storage_root or str(local_storage())
        warehouse = warehouse or str(nocloud.default_warehouse_path())
    if storage_root:
        os.environ[nocloud.STORAGE_ROOT_VARIABLE] = str(Path(storage_root).resolve())
    if warehouse:
        os.environ[nocloud.WAREHOUSE_VARIABLE] = str(Path(warehouse).resolve())


def _previous(request: RunRequest) -> RunResult | None:
    if not request.resume:
        return None
    try:
        return RunResult.read(request.resume)
    except (OSError, ValueError, KeyError) as error:
        raise ApplicationError(
            f"Cannot read the run summary {request.resume}: {error}"
        ) from None


def _run_one(
    request: RunRequest,
    plan: Plan,
    previous: RunResult | None,
    on_task: TaskListener | None,
) -> RunOutcome:
    context = _run_context(request, plan, previous)
    summary = _summary_path(request, context)
    log_file = log_of(summary)
    selected = _selection(request, plan, previous)
    if selected is not None and not selected:
        return RunOutcome(plan.dag_id)

    def save(so_far: RunResult) -> None:
        so_far.local = request.local
        so_far.write(summary)

    try:
        with _log_to(log_file, again=previous is not None):
            result = run_plan(
                plan,
                context,
                retry_delay=request.retry_delay,
                select=selected,
                previous=previous,
                on_task=on_task,
                save=save,
            )
    except PlanNotRunnable as error:
        return RunOutcome(plan.dag_id, not_runnable=str(error))
    failed = [
        task
        for task in result.tasks
        if task.error and (selected is None or task.task_id in selected)
    ]
    return RunOutcome(plan.dag_id, result, summary, failed, log=log_file)


def log_of(summary: Path) -> Path:
    """The file with the log of a run: beside its summary, with its name."""
    return summary.with_name(f"{summary.name.removesuffix('.json')}.log")


@contextmanager
def _log_to(path: Path, again: bool) -> Generator[None]:
    """Write the log to ``path`` too, after what it has when the run goes on ``again``."""
    if path.exists() and not path.is_file():
        yield
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    handler = logging.FileHandler(path, mode="a" if again else "w", encoding="utf-8")
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    logger = logging.getLogger()
    logger.addHandler(handler)
    try:
        yield
    finally:
        logger.removeHandler(handler)
        handler.close()


def _run_context(
    request: RunRequest, plan: Plan, previous: RunResult | None
) -> RunContext:
    if previous is None:
        context = RunContext(
            logical_date=request.logical_date or datetime.now(UTC),
            data_interval_start=request.data_interval_start,
            data_interval_end=request.data_interval_end,
            run_id=request.run_id or "",
            dag_id=plan.dag_id,
            params=dict(request.params),
        )
        return replace(context, run_id=context.run_id or local_run_id(context))
    if request.logical_date or request.data_interval_start or request.data_interval_end:
        raise ApplicationError(
            "A resumed run keeps the dates of the earlier one: give no dates"
        )
    if request.run_id and request.run_id != previous.run_id:
        raise ApplicationError(
            "A resumed run keeps the run id of the earlier one: give no run id"
        )
    if previous.dag_id != plan.dag_id:
        raise ApplicationError(
            f"{request.resume} is a run of {previous.dag_id!r}, not {plan.dag_id!r}"
        )
    context = previous.context
    return replace(context, params={**context.params, **request.params})


def _selection(
    request: RunRequest, plan: Plan, previous: RunResult | None
) -> set | None:
    """The task ids a partial run selects, or None for every task."""
    if not (request.only or request.from_tasks):
        if previous is None:
            return None
        succeeded = {
            task.task_id for task in previous.tasks if task.state is TaskState.SUCCESS
        }
        return set(plan.tasks) - succeeded
    selected = plan.select(request.only) if request.only else set()
    if request.from_tasks:
        selected |= plan.downstream_of(plan.select(request.from_tasks))
    return selected


def _summary_path(request: RunRequest, context: RunContext) -> Path:
    """A resumed run updates its own summary, unless another one is named."""
    given = request.summary or request.resume
    if given:
        return Path(given)
    safe_run_id = re.sub(r"[^A-Za-z0-9_.-]+", "-", context.run_id)
    return local_runs() / context.dag_id / f"{safe_run_id}.json"
