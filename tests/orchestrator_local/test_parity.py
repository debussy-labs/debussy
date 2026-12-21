"""The local orchestrator builds every example with the same task ids, groups and
edges as the Airflow orchestrator's snapshots."""

import json
from pathlib import Path

import inject
import pytest

from debussy.core.config.loading import find_yaml_pipelines
from debussy.core.contracts.workflow import build_workflow
from debussy.orchestrator.local import LocalWorkflowService, validate_plan

REPO_ROOT = Path(__file__).resolve().parents[2]
EXAMPLES_DIR = REPO_ROOT / "examples"
SNAPSHOTS_DIR = REPO_ROOT / "tests/characterization/snapshots"
EXAMPLES = list(find_yaml_pipelines(EXAMPLES_DIR, EXAMPLES_DIR / "environment.yaml"))


@pytest.fixture
def example_environment(monkeypatch):
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(REPO_ROOT))
    monkeypatch.setenv("DEBUSSY__PROJECT", "snapshot-project")
    inject.clear()
    yield
    inject.clear()


def _load(example):
    try:
        return example.load()
    except ImportError as error:  # a composition needs an extra
        pytest.skip(f"needs {error.name}")


@pytest.mark.parametrize(
    "example",
    EXAMPLES,
    ids=[Path(e.source).relative_to(EXAMPLES_DIR).as_posix() for e in EXAMPLES],
)
def test_local_plan_matches_the_airflow_snapshot(example_environment, example):
    config, composition_cls = _load(example)
    built = build_workflow(config, composition_cls, LocalWorkflowService())
    # A pipeline with split_by_movement gives one plan per movement.
    for plan in built if isinstance(built, list) else [built]:
        _assert_matches_snapshot(plan)


def _assert_matches_snapshot(plan):
    snapshot = json.loads(
        (SNAPSHOTS_DIR / f"{plan.dag_id}.json").read_text(encoding="utf-8")
    )

    assert {
        group.id: group.parent.id if group.parent else None
        for group in plan.groups.values()
    } == {
        group_id: group["parent_group"]
        for group_id, group in snapshot["task_groups"].items()
    }
    assert {
        task.id: (task.group.id if task.group else None, sorted(task.upstream))
        for task in plan.tasks.values()
    } == {
        task_id: (task["task_group"], task["upstream"])
        for task_id, task in snapshot["tasks"].items()
    }


def _plan_of(name):
    example = next(e for e in EXAMPLES if name in e.source)
    config, composition_cls = _load(example)
    return build_workflow(config, composition_cls, LocalWorkflowService())


def test_the_gcp_examples_validate_locally(example_environment):
    assert validate_plan(_plan_of("bigquery_ingestion_incr")) == []
    assert validate_plan(_plan_of("mysql_sakila_ingestion_serverless")) == []


def test_the_dbt_examples_validate_locally(example_environment):
    assert validate_plan(_plan_of("sakila_transformation")) == []
    assert validate_plan(_plan_of("duckdb_sakila_transformation")) == []
