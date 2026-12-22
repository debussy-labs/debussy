from enum import Enum

from airflow.sdk import CronDataIntervalTimetable, TaskGroup, chain

from debussy.core.contracts.tasks import validate_tasks
from debussy.core.contracts.workflow import PWorkflowService
from debussy.orchestrator.airflow.dag.arguments import dag_arguments
from debussy.orchestrator.airflow.dag.run_dates import DebussyDAG
from debussy.orchestrator.airflow.tasks.build import build_task, resolve_task_results

#: Schedule strings that are not cron expressions.
NON_CRON_SCHEDULES = {"@once", "@continuous"}


def data_interval_timetable(schedule, timezone):
    """The timetable of a cron ``schedule`` string, with a data interval.

    It is one whose runs cover a data interval, from the previous schedule time to the
    run's own.

    Debussy's pipelines read their window from the run's data interval
    (``<PREFIX>_WINDOW_START`` and ``_WINDOW_END``, ``data_interval_start``
    and ``data_interval_end``). Airflow 3 turns a cron string into a
    ``CronTriggerTimetable`` by default (``[scheduler]
    create_cron_data_intervals = False``), whose data interval is a single
    point in time: every window would be empty and every load would replace
    a partition with no rows. A ``CronDataIntervalTimetable`` gives each run
    the interval from the previous schedule time to its own, as Airflow 2 and
    Debussy 1.x did, whatever that setting says. Other schedules (None,
    ``@once``, ``@continuous``, timedeltas, timetables) are left to Airflow.
    """
    if not isinstance(schedule, str) or schedule in NON_CRON_SCHEDULES:
        return None
    return CronDataIntervalTimetable(schedule, timezone)


class GroupColor(Enum):
    MOVEMENT = "#f7dbdb"
    PHRASE = "#dcedfc"
    MOTIF = "#fff684"


class AirflowService(PWorkflowService):
    @staticmethod
    def motif_group(group_id, workflow_dag, phrase_group: TaskGroup, description=""):
        return TaskGroup(
            group_id=group_id,
            dag=workflow_dag,
            parent_group=phrase_group,
            tooltip=description,
            ui_color=GroupColor.MOTIF.value,
        )

    @staticmethod
    def phrase_group(group_id, workflow_dag, movement_group, description=""):
        return TaskGroup(
            group_id=group_id,
            dag=workflow_dag,
            parent_group=movement_group,
            tooltip=description,
            ui_color=GroupColor.PHRASE.value,
        )

    @staticmethod
    def movement_group(group_id, workflow_dag, description=""):
        return TaskGroup(
            group_id=group_id,
            dag=workflow_dag,
            tooltip=description,
            ui_color=GroupColor.MOVEMENT.value,
        )

    @staticmethod
    def workflow_dag(dag_id, pipeline=None, **kwargs):
        if pipeline is not None:
            kwargs = {**dag_arguments(pipeline), **kwargs}
        dag = DebussyDAG(dag_id=dag_id, **kwargs)
        timetable = data_interval_timetable(kwargs.get("schedule"), dag.timezone)
        if timetable is not None:
            dag.timetable = timetable
        return dag

    @staticmethod
    def chain_tasks(*tasks):
        return chain(*tasks)

    @staticmethod
    def build_tasks(group_id, specs, workflow_dag, phrase_group, grouped=True):
        specs = validate_tasks(specs)
        if not specs:
            raise ValueError(f"Motif {group_id!r} has no tasks")
        if grouped:
            parent = AirflowService.motif_group(
                group_id=group_id, workflow_dag=workflow_dag, phrase_group=phrase_group
            )
        elif len(specs) == 1:
            parent = phrase_group
        else:
            raise ValueError(
                f"Motif {group_id!r} has {len(specs)} tasks: only a motif with"
                " one task can build it outside a motif group"
            )
        tasks, task_ids = [], {}
        for spec in specs:
            spec = resolve_task_results(spec, task_ids, workflow_dag.dag_id)
            task = build_task(spec, dag=workflow_dag, task_group=parent)
            task_ids[spec.name] = task.task_id
            tasks.append(task)
        if len(tasks) > 1:
            chain(*tasks)
        return parent if grouped else tasks[0]
