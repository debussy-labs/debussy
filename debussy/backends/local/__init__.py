"""Local backend: builds a pipeline as a plain graph and runs it in-process,
without Airflow.

``LocalWorkflowService`` records the graph (``Plan``) and ``validate_plan``
checks that this backend can run it. ``run_plan`` runs it in-process.
"""

from debussy.backends.local.actions import LOCAL_CAPABILITIES, actions
from debussy.backends.local.plan import Group, Plan, PlannedTask
from debussy.backends.local.runner import (
    PlanNotRunnable,
    RunResult,
    TaskRun,
    TaskState,
    run_plan,
)
from debussy.backends.local.service import LocalWorkflowService
from debussy.backends.local.validate import Problem, validate_plan

__all__ = [
    "LOCAL_CAPABILITIES",
    "Group",
    "LocalWorkflowService",
    "Plan",
    "PlannedTask",
    "PlanNotRunnable",
    "Problem",
    "RunResult",
    "TaskRun",
    "TaskState",
    "actions",
    "run_plan",
    "validate_plan",
]
