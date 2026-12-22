"""Run dates for Airflow 3 runs that have no logical date.

Airflow 3 can trigger a run without a logical date (the default for a manual
run from the UI or ``airflow dags trigger``). Such a run has no
``logical_date``, ``data_interval_*``, ``ds`` or ``ts*`` in its template
context, so every Debussy template, which reads the run's dates, fails with
``UndefinedError``.

A Debussy DAG treats such a run as if it had been triggered with its
``run_after`` time as logical date, which is what passing ``--logical-date``
with the trigger time does: the data interval comes from the DAG's timetable.

Its templates can also use ``run_start``: when the run started, read from the
XCom of the movement's ``begin_dag`` task (``StartOperator``). Unlike
``dag_run.start_date``, which Airflow resets when tasks of a finished run are
cleared, it keeps its value as long as ``begin_dag`` is not run again, so a
task rerun alone still finds the files the first run wrote (issue #35).
"""

import copy
from collections.abc import Mapping, MutableMapping
from datetime import datetime
from typing import Any

import jinja2
import jinja2.runtime
from airflow.sdk import DAG


def _coerce(value):
    from airflow.sdk import timezone

    return timezone.coerce_datetime(value)


def _data_interval(dag, logical_date) -> tuple[Any, Any]:
    try:
        from airflow.serialization.encoders import coerce_to_core_timetable

        timetable = coerce_to_core_timetable(dag.timetable)
        interval = timetable.infer_manual_data_interval(run_after=logical_date)
        return _coerce(interval.start), _coerce(interval.end)
    except Exception:  # no airflow-core on the worker, or an unusual timetable
        return logical_date, logical_date


def run_dates(dag, run_after) -> dict:
    """The date keys of the template context of a run at ``run_after``."""
    logical_date = _coerce(run_after)
    start, end = _data_interval(dag, logical_date)
    ds = logical_date.strftime("%Y-%m-%d")
    ts = logical_date.isoformat()
    return {
        "logical_date": logical_date,
        "ds": ds,
        "ds_nodash": ds.replace("-", ""),
        "ts": ts,
        "ts_nodash": logical_date.strftime("%Y%m%dT%H%M%S"),
        "ts_nodash_with_tz": ts.replace("-", "").replace(":", ""),
        "data_interval_start": start,
        "data_interval_end": end,
    }


def missing_run_dates(context: Mapping[str, Any]) -> dict:
    """The run dates ``context`` lacks because its run has no logical date."""
    if context.get("logical_date") is not None:
        return {}
    run_after: Any | None = getattr(context.get("dag_run"), "run_after", None)
    if run_after is None:
        return {}
    return {
        key: value
        for key, value in run_dates(context.get("dag"), run_after).items()
        if context.get(key) is None
    }


def fill_run_dates(context: MutableMapping[str, Any]) -> None:
    """Add the run dates to ``context`` when the run has no logical date."""
    context.update(missing_run_dates(context))


#: The task id suffix of the task whose XCom holds the run start.
BEGIN_TASK_SUFFIX = "begin_dag"


def begin_task_id(task) -> str | None:
    """The ``begin_dag`` task id upstream of ``task`` with the longest shared prefix.

    It shares the longest task id prefix with ``task`` (its own movement's), or None.
    """
    candidates = [
        upstream.task_id
        for upstream in task.get_flat_relatives(upstream=True)
        if upstream.task_id.rsplit(".", 1)[-1] == BEGIN_TASK_SUFFIX
    ]
    if not candidates:
        return None

    def shared_prefix(task_id: str) -> int:
        count = 0
        for mine, theirs in zip(
            task.task_id.split("."), task_id.split("."), strict=False
        ):
            if mine != theirs:
                break
            count += 1
        return count

    return max(sorted(candidates), key=shared_prefix)


def run_start(context: Mapping[str, Any]):
    """When the run started.

    It is the ``current_date`` the movement's ``begin_dag`` task returned, else
    ``dag_run.start_date``.
    """
    ti = context.get("ti") or context.get("task_instance")
    task = context.get("task") or getattr(ti, "task", None)
    begin = begin_task_id(task) if task is not None else None
    if ti is not None and begin is not None:
        try:
            value = ti.xcom_pull(task_ids=begin)
        except Exception:  # no XCom backend, e.g. rendering outside a run
            value = None
        if isinstance(value, Mapping) and value.get("current_date"):
            return _coerce(datetime.fromisoformat(value["current_date"]))
    return getattr(context.get("dag_run"), "start_date", None)


class _LazyRunStart:
    """``run_start`` for templates, read only when a template uses it."""

    def __init__(self, context: Mapping[str, Any]):
        self._context = context
        self._resolved = False
        self._value = None

    def _get(self):
        if not self._resolved:
            self._value = run_start(self._context)
            self._resolved = True
        return self._value

    def __getattr__(self, name):
        return getattr(self._get(), name)

    def __str__(self):
        return str(self._get())

    def __format__(self, spec):
        return format(self._get(), spec)


class RunDatesContext(jinja2.runtime.Context):
    """Jinja context that adds the run dates when the run has none, and ``run_start``.

    Airflow renders through ``environment.context_class`` directly, without
    ``Template.render``, so the values are added here.
    """

    def __init__(self, environment, parent, name, blocks, globals=None):
        dates = missing_run_dates(parent)
        if dates or "run_start" not in parent:
            parent = copy.copy(parent)
            parent.update(dates)
            parent.setdefault("run_start", _LazyRunStart(parent))
        super().__init__(environment, parent, name, blocks, globals)


class DebussyDAG(DAG):
    """An Airflow DAG whose templates also render in runs without a logical date.

    Everything else is Airflow's ``DAG``.
    """

    def get_template_env(self, *, force_sandboxed: bool = False) -> jinja2.Environment:
        env = super().get_template_env(force_sandboxed=force_sandboxed)
        env.context_class = RunDatesContext
        return env
