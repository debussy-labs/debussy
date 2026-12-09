"""Debussy DAGs render their templates in runs without a logical date."""

import datetime as dt
from types import SimpleNamespace

import pytest

pytest.importorskip("airflow")

import pendulum  # noqa: E402
from airflow.sdk.definitions.context import render_template  # noqa: E402

from debussy.orchestrator.airflow.dag.run_dates import (  # noqa: E402
    DebussyDAG,
    fill_run_dates,
)
from debussy.orchestrator.airflow.dag.service import AirflowService  # noqa: E402

RUN_AFTER = pendulum.datetime(2026, 3, 4, 5, 6, 7, tz="UTC")
TEMPLATE = (
    "{{ logical_date.strftime('%Y-%m-%d') }}|{{ ds }}|{{ ts_nodash }}"
    "|{{ data_interval_end.strftime('%Y-%m-%d 00:00:00') }}"
)


def _dag(**kwargs):
    return AirflowService.workflow_dag(
        "run_dates", schedule="0 3 * * *", start_date=dt.datetime(2026, 1, 1), **kwargs
    )


def _dateless_context(dag):
    # What Airflow 3 passes for a run triggered without a logical date.
    return {"dag": dag, "dag_run": SimpleNamespace(run_after=RUN_AFTER)}


def test_workflow_dags_are_debussy_dags():
    assert isinstance(_dag(), DebussyDAG)


@pytest.mark.parametrize("native", [False, True])
def test_templates_render_without_a_logical_date(native):
    dag = _dag(render_template_as_native_obj=native)
    template = dag.get_template_env().from_string(TEMPLATE)
    expected = "2026-03-04|2026-03-04|20260304T050607|2026-03-04 00:00:00"
    # Airflow renders through the environment's context class ...
    assert render_template(template, _dateless_context(dag), native=native) == expected
    # ... and Template.render does too.
    assert template.render(**_dateless_context(dag)) == expected


def test_the_logical_date_of_the_run_wins():
    dag = _dag()
    logical_date = pendulum.datetime(2022, 1, 1, tz="UTC")
    context = {
        **_dateless_context(dag),
        "logical_date": logical_date,
        "ds": "2022-01-01",
        "ts_nodash": "20220101T000000",
        "data_interval_end": logical_date,
    }
    rendered = dag.get_template_env().from_string(TEMPLATE).render(**context)
    assert rendered == "2022-01-01|2022-01-01|20220101T000000|2022-01-01 00:00:00"


def test_fill_run_dates_uses_the_timetable():
    context = _dateless_context(_dag())
    fill_run_dates(context)
    assert context["logical_date"] == RUN_AFTER
    assert context["ds_nodash"] == "20260304"
    # A cron schedule covers the interval up to the last schedule time.
    assert context["data_interval_start"] == pendulum.datetime(2026, 3, 3, 3, tz="UTC")
    assert context["data_interval_end"] == pendulum.datetime(2026, 3, 4, 3, tz="UTC")


def test_fill_run_dates_needs_run_after():
    context = {"dag": _dag(), "dag_run": None}
    fill_run_dates(context)
    assert "logical_date" not in context


# ---------------------------------------------------------------------------
# run_start
# ---------------------------------------------------------------------------
RUN_START_TEMPLATE = "{{ run_start.strftime('%Y-%m-%d %H:%M:%S%z') }}"
FIRST_START = "2026-03-04T05:06:30.123456+00:00"
RERUN_START = pendulum.datetime(2026, 3, 5, 9, 0, 0, tz="UTC")


class FakeTaskInstance:
    def __init__(self, xcoms):
        self.xcoms = xcoms
        self.pulled = []

    def xcom_pull(self, task_ids):
        self.pulled.append(task_ids)
        return self.xcoms.get(task_ids)


def _movements_dag():
    """Two movements, the second after the first, each with a begin_dag."""
    from airflow.providers.standard.operators.empty import EmptyOperator

    dag = _dag()
    tasks = {}
    for movement in ("A", "B"):
        begin = EmptyOperator(task_id=f"{movement}.Start.begin_dag", dag=dag)
        load = EmptyOperator(task_id=f"{movement}.Load.load", dag=dag)
        begin >> load
        tasks[movement] = (begin, load)
    tasks["A"][1] >> tasks["B"][0]
    return dag, tasks


def _render(dag, task, ti, start_date=RERUN_START):
    context = {
        "dag": dag,
        "task": task,
        "ti": ti,
        "logical_date": pendulum.datetime(2026, 3, 4, tz="UTC"),
        "dag_run": SimpleNamespace(start_date=start_date),
    }
    return dag.get_template_env().from_string(RUN_START_TEMPLATE).render(**context)


def test_begin_task_is_the_one_of_the_tasks_movement():
    from debussy.orchestrator.airflow.dag.run_dates import begin_task_id

    _, tasks = _movements_dag()
    assert begin_task_id(tasks["A"][1]) == "A.Start.begin_dag"
    # B's load is downstream of both begin tasks: its own movement's wins.
    assert begin_task_id(tasks["B"][1]) == "B.Start.begin_dag"
    assert begin_task_id(tasks["A"][0]) is None


def test_run_start_survives_a_cleared_dag_run_start_date():
    """Issue #35: clearing a task of a finished run resets dag_run.start_date,
    but begin_dag's XCom stays, so the rerun builds the first run's path."""
    dag, tasks = _movements_dag()
    ti = FakeTaskInstance({"B.Start.begin_dag": {"current_date": FIRST_START}})

    assert _render(dag, tasks["B"][1], ti) == "2026-03-04 05:06:30+0000"
    assert ti.pulled == ["B.Start.begin_dag"]


def test_run_start_falls_back_to_the_dag_run_start_date():
    dag, tasks = _movements_dag()
    # begin_dag ran again (its XCom is gone), or the task has no begin task.
    assert _render(dag, tasks["A"][1], FakeTaskInstance({})) == (
        "2026-03-05 09:00:00+0000"
    )
    assert _render(dag, tasks["A"][0], FakeTaskInstance({})) == (
        "2026-03-05 09:00:00+0000"
    )


def test_run_start_is_read_only_when_used():
    dag, tasks = _movements_dag()
    ti = FakeTaskInstance({})
    context = {"dag": dag, "task": tasks["A"][1], "ti": ti, "ds": "2026-03-04"}
    template = dag.get_template_env().from_string("{{ ds }}")
    assert template.render(**context) == "2026-03-04"
    assert ti.pulled == []


@pytest.mark.parametrize("create_cron_data_intervals", ["True", "False"])
def test_cron_schedules_cover_a_data_interval(monkeypatch, create_cron_data_intervals):
    # Airflow 3 defaults to CronTriggerTimetable, whose interval is one point
    # in time: every ingestion window would be empty.
    monkeypatch.setenv(
        "AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS", create_cron_data_intervals
    )
    dag = AirflowService.workflow_dag(
        "daily",
        schedule="@daily",
        start_date=pendulum.datetime(2006, 2, 15, tz="America/Sao_Paulo"),
    )
    assert type(dag.timetable).__name__ == "CronDataIntervalTimetable"
    assert str(dag.timetable.timezone) == "America/Sao_Paulo"


@pytest.mark.parametrize("schedule", [None, "@once", "@continuous"])
def test_other_schedules_are_left_to_airflow(schedule):
    dag = AirflowService.workflow_dag(
        "other",
        schedule=schedule,
        start_date=pendulum.datetime(2006, 2, 15),
        max_active_runs=1,
    )
    assert type(dag.timetable).__name__ != "CronDataIntervalTimetable"
