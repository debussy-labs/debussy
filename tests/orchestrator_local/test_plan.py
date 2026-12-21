"""``LocalWorkflowService``, ``Plan`` and ``validate_plan``."""

import pytest

from debussy.core.contracts.actions.warehouse import WAREHOUSE_TYPE_VARIABLE
from debussy.core.contracts.tasks import Capability, TaskSpec
from debussy.orchestrator.local import (
    LOCAL_CAPABILITIES,
    LocalWorkflowService,
    Problem,
    actions,
    validate_plan,
)


def call(**kwargs):
    return kwargs


def spec(name, **kwargs):
    return TaskSpec(name=name, action=call, **kwargs)


@pytest.fixture
def service():
    return LocalWorkflowService()


@pytest.fixture
def phrase(service):
    plan = service.workflow_dag("pipe", schedule="@daily")
    movement = service.movement_group("M", plan)
    return plan, service.phrase_group("P", plan, movement)


def test_ids_are_prefixed_like_airflow_task_groups(service, phrase):
    plan, phrase_group = phrase
    group = service.build_tasks("Motif", [spec("a"), spec("b")], plan, phrase_group)

    assert group.id == "M.P.Motif"
    assert list(plan.tasks) == ["M.P.Motif.a", "M.P.Motif.b"]
    assert plan.edges() == [("M.P.Motif.a", "M.P.Motif.b")]
    assert plan.tasks["M.P.Motif.b"].motif_tasks == {
        "a": "M.P.Motif.a",
        "b": "M.P.Motif.b",
    }
    assert plan.dag_kwargs == {"schedule": "@daily"}


def test_a_single_task_can_skip_the_motif_group(service, phrase):
    plan, phrase_group = phrase
    task = service.build_tasks("End", [spec("End")], plan, phrase_group, grouped=False)

    assert task.id == "M.P.End"
    assert "M.P.End" not in plan.groups


def test_build_tasks_rejects_bad_motifs(service, phrase):
    plan, phrase_group = phrase
    with pytest.raises(ValueError, match="has no tasks"):
        service.build_tasks("Empty", [], plan, phrase_group)
    with pytest.raises(ValueError, match="only a motif with one task"):
        service.build_tasks("Two", [spec("a"), spec("b")], plan, phrase_group, False)
    with pytest.raises(ValueError, match="Duplicate task name"):
        service.build_tasks("Dup", [spec("a"), spec("a")], plan, phrase_group)


def test_duplicate_group_ids_are_rejected(service, phrase):
    plan, _ = phrase
    with pytest.raises(ValueError, match="Duplicate group id 'M'"):
        service.movement_group("M", plan)


def test_chaining_groups_links_leaves_to_roots(service, phrase):
    plan, phrase_group = phrase
    first = service.motif_group("First", plan, phrase_group)
    for name in ("x", "y"):  # two parallel leaves
        plan.add_task(spec(name), first)
    second = service.build_tasks("Second", [spec("a"), spec("b")], plan, phrase_group)

    service.chain_tasks(first, second)

    assert plan.edges() == [
        ("M.P.First.x", "M.P.Second.a"),
        ("M.P.First.y", "M.P.Second.a"),
        ("M.P.Second.a", "M.P.Second.b"),
    ]


def test_topological_order_keeps_build_order_among_ready_tasks(service, phrase):
    plan, phrase_group = phrase
    late = service.build_tasks("Late", [spec("t")], plan, phrase_group)
    early = service.build_tasks("Early", [spec("t")], plan, phrase_group)
    service.chain_tasks(early, late)

    assert [task.id for task in plan.topological_order()] == [
        "M.P.Early.t",
        "M.P.Late.t",
    ]


def test_cycles_are_reported(service, phrase):
    plan, phrase_group = phrase
    a = service.build_tasks("A", [spec("t")], plan, phrase_group)
    b = service.build_tasks("B", [spec("t")], plan, phrase_group)
    service.chain_tasks(a, b)
    service.chain_tasks(b, a)

    with pytest.raises(ValueError, match="Cycle"):
        plan.topological_order()
    assert validate_plan(plan)[0].message.startswith("Cycle")


def test_validate_accepts_what_the_local_orchestrator_runs(service, phrase):
    plan, phrase_group = phrase
    service.build_tasks(
        "Motif",
        [
            TaskSpec(name="begin", action="debussy.begin"),
            spec("work", params={"q": "{{ ds }}"}, templated={"q"}, retries=2),
        ],
        plan,
        phrase_group,
    )
    assert validate_plan(plan) == []


def test_validate_reports_every_problem(service, phrase):
    plan, phrase_group = phrase
    service.build_tasks(
        "Motif",
        [
            TaskSpec(name="query", action="nowhere.query"),
            spec("native", requires={Capability.NATIVE_OPERATOR}),
        ],
        plan,
        phrase_group,
    )

    assert validate_plan(plan) == [
        Problem(
            "M.P.Motif.query",
            "no local implementation of action 'nowhere.query'",
        ),
        Problem(
            "M.P.Motif.native",
            "needs capabilities the local orchestrator lacks: native_operator",
        ),
    ]
    assert str(validate_plan(plan)[0]).startswith("M.P.Motif.query: ")


def test_local_capabilities_and_actions():
    assert Capability.SCHEDULING not in LOCAL_CAPABILITIES
    assert Capability.NATIVE_OPERATOR not in LOCAL_CAPABILITIES
    assert {"debussy.begin", "debussy.noop"} <= actions.names()
    assert actions.resolve("debussy.noop")(anything=1) is None


def test_to_dict(service, phrase):
    plan, phrase_group = phrase
    service.build_tasks(
        "Motif",
        [TaskSpec(name="begin", action="debussy.begin"), spec("work", retries=1)],
        plan,
        phrase_group,
    )
    data = plan.to_dict()

    assert data["dag_id"] == "pipe"
    assert data["groups"]["M.P.Motif"] == {"kind": "motif", "parent": "M.P"}
    assert data["tasks"][0]["action"] == "debussy.begin"
    assert data["tasks"][1] == {
        "id": "M.P.Motif.work",
        "group": "M.P.Motif",
        "action": f"{__name__}.call",
        "upstream": ["M.P.Motif.begin"],
        "templated": [],
        "retries": 1,
        "always_run": False,
    }


def test_select_and_downstream_of(service, phrase):
    plan, phrase_group = phrase
    a = service.build_tasks("A", [spec("x"), spec("y")], plan, phrase_group)
    b = service.build_tasks("B", [spec("x")], plan, phrase_group)
    service.chain_tasks(a, b)

    assert plan.select(["M.P.A.y"]) == {"M.P.A.y"}
    assert plan.select(["*.x"]) == {"M.P.A.x", "M.P.B.x"}
    with pytest.raises(ValueError, match="No task of 'pipe' matches 'zzz'"):
        plan.select(["zzz"])
    assert plan.downstream_of({"M.P.A.y"}) == {"M.P.A.y", "M.P.B.x"}
    assert validate_plan(plan, task_ids={"M.P.B.x"}) == []


def test_a_column_the_warehouse_has_no_type_for_is_a_problem(
    service, phrase, monkeypatch
):
    monkeypatch.setenv(WAREHOUSE_TYPE_VARIABLE, "duckdb")
    plan, phrase_group = phrase
    price = {"name": "price", "type": "DECIMAL(76, 38)"}
    create = TaskSpec(
        name="create",
        action="warehouse.create_table",
        params={"table": "p.d.t", "columns": [price], "type_system": "iso"},
    )
    service.build_tasks("T", [create], plan, phrase_group)
    (problem,) = validate_plan(plan)
    assert problem.task_id == "M.P.T.create"
    assert "Column price: DuckDB has no type" in problem.message
