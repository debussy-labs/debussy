"""Load a pipeline, build its local plans, and check that they can run."""

import runpy
from dataclasses import dataclass
from pathlib import Path

from debussy.application.environment import pipeline_environment_file
from debussy.application.errors import ApplicationError, MovementNotChosen
from debussy.core.config.loading import (
    YAML_SUFFIXES,
    import_object,
    load_yaml_pipeline,
    python_pipeline,
)
from debussy.core.contracts.workflow import build_workflow
from debussy.orchestrator.local import (
    LocalWorkflowService,
    Plan,
    Problem,
    validate_plan,
)


def _is_yaml(target: str) -> bool:
    return target.lower().endswith(YAML_SUFFIXES)


def load_python_target(target: str):
    """The object a ``file.py:name`` or ``module:name`` target names."""
    location, _, name = target.rpartition(":")
    if not location or not name:
        raise ApplicationError(
            f"Expected a YAML file, file.py:name or module:name: {target}"
        )
    if location.endswith(".py"):
        path = Path(location)
        if not path.is_file():
            raise ApplicationError(f"No such file: {location}")
        namespace = runpy.run_path(str(path))
        try:
            return namespace[name]
        except KeyError:
            raise ApplicationError(f"{location} defines no {name!r}") from None
    return import_object(target)


def build_plans(
    target: str, environment_file: str | None, movement: str | None = None
) -> list[Plan]:
    """Load a pipeline and build its local plans.

    One plan, or one per movement for a pipeline with
    ``pipeline.split_by_movement: true``. ``movement`` keeps only the plan of
    that movement (its name, or the plan's id ``<pipeline id>.<movement>``).
    """
    if _is_yaml(target):
        path = Path(target)
        environment = pipeline_environment_file(path, environment_file)
        config, composition_cls = load_yaml_pipeline(path, environment)
    else:
        config, composition_cls = python_pipeline(load_python_target(target))
    built = build_workflow(config, composition_cls, LocalWorkflowService())
    plans = built if isinstance(built, list) else [built]
    if not plans or not all(isinstance(plan, Plan) for plan in plans):
        raise ApplicationError(f"{target} did not build a pipeline")
    if movement is None:
        return plans
    if not config.pipeline.split_by_movement:
        raise ApplicationError(
            "A movement can be chosen in a pipeline built per movement "
            f"(pipeline.split_by_movement: true); {config.pipeline.id} is one "
            "workflow"
        )
    chosen = [
        plan
        for plan in plans
        if plan.dag_id in (movement, f"{config.pipeline.id}.{movement}")
    ]
    if not chosen:
        names = ", ".join(
            plan.dag_id.removeprefix(f"{config.pipeline.id}.") for plan in plans
        )
        raise ApplicationError(
            f"No movement {movement!r} in {target}; its movements: {names}"
        )
    return chosen


def build_plan(target: str, environment_file: str | None) -> Plan:
    """Load a pipeline and build its local plan: a pipeline built as one workflow."""
    plans = build_plans(target, environment_file)
    if len(plans) != 1:
        raise MovementNotChosen(f"{target} builds one workflow per movement")
    return plans[0]


@dataclass(frozen=True)
class WorkflowValidation:
    """Whether a plan can run locally, and what stops it."""

    id: str
    tasks: int
    problems: list[Problem]

    @property
    def ok(self) -> bool:
        return not self.problems

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "ok": self.ok,
            "tasks": self.tasks,
            "problems": _problems(self.problems),
        }


@dataclass(frozen=True)
class Validation:
    """Whether a pipeline can run locally: one workflow, or one per movement."""

    workflows: list[WorkflowValidation]

    @property
    def ok(self) -> bool:
        return all(workflow.ok for workflow in self.workflows)

    def to_dict(self) -> dict:
        return {
            "ok": self.ok,
            "workflows": [workflow.to_dict() for workflow in self.workflows],
        }


def validate(plans: list[Plan]) -> Validation:
    """Check that ``plans`` can run locally."""
    return Validation(
        [
            WorkflowValidation(plan.dag_id, len(plan.tasks), validate_plan(plan))
            for plan in plans
        ]
    )


def plan_to_dict(plan: Plan) -> dict:
    """The plan as data, with what stops it from running locally."""
    return {**plan.to_dict(), "problems": _problems(validate_plan(plan))}


def _problems(problems: list[Problem]) -> list[dict]:
    return [
        {"task_id": problem.task_id, "message": problem.message} for problem in problems
    ]
