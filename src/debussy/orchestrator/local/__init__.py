"""Local orchestrator: builds a pipeline as a plain graph and runs it in-process.

It runs without Airflow.

``LocalWorkflowService`` records the graph (``Plan``) and ``validate_plan``
checks that this orchestrator can run it. ``run_plan`` runs it in-process.
"""

from debussy.orchestrator.local.actions import LOCAL_CAPABILITIES, actions
from debussy.orchestrator.local.plan import Group, Plan, PlannedTask
from debussy.orchestrator.local.runner import (
    PlanNotRunnable,
    RunResult,
    TaskListener,
    TaskRun,
    TaskState,
    local_run_id,
    run_plan,
)
from debussy.orchestrator.local.service import LocalWorkflowService
from debussy.orchestrator.local.validate import Problem, validate_plan

__all__ = [
    "LOCAL_CAPABILITIES",
    "Group",
    "LocalWorkflowService",
    "Plan",
    "PlannedTask",
    "PlanNotRunnable",
    "Problem",
    "RunResult",
    "TaskListener",
    "TaskRun",
    "TaskState",
    "actions",
    "local_run_id",
    "run_plan",
    "validate_plan",
]
