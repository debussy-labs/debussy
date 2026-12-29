"""The ``synthetic_to_rdbms`` pipelines: their config and the workflows they build."""

import dataclasses
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from debussy.core.config.loading import load_yaml_pipeline
from debussy.core.contracts.workflow import build_workflow
from debussy.orchestrator.local.service import LocalWorkflowService
from tests.engine_synthetic.tables import child, column, table

REPO_ROOT = Path(__file__).resolve().parents[2]
ENVIRONMENT_FILE = REPO_ROOT / "examples/environment.yaml"
PIPELINE_FILE = REPO_ROOT / "tests/resource/yaml/synthetic_to_rdbms/retail_oltp.yaml"


def _pipeline(*movements, **more) -> dict:
    return {
        "composition_type": "synthetic_to_rdbms",
        "name": "shop",
        "target": {"type": "sqlite", "name": "shop", "connection": "env:SHOP_WRITE"},
        "pipeline": {"id": "shop", "start_date": "2026-01-01"},
        "movements": list(movements) or [table()],
        **more,
    }


@pytest.fixture
def load(tmp_path):
    def _load(pipeline: dict):
        path = tmp_path / "composition.yaml"
        path.write_text(yaml.safe_dump(pipeline, sort_keys=False))
        return load_yaml_pipeline(path, ENVIRONMENT_FILE)

    return _load


def _plan(loaded):
    return build_workflow(*loaded, LocalWorkflowService())


def _generate_tasks(plan) -> dict:
    return {
        task.spec.params["movement"]: task
        for task in plan.tasks.values()
        if task.spec.name == "generate_data"
    }


def test_the_defaults(load):
    config, _ = load(_pipeline())
    assert (config.generator.seed, config.generator.locale) == (0, "en_US")
    assert config.pipeline.max_active_runs == 1
    kept, _ = load(
        _pipeline(
            pipeline={"id": "x", "start_date": "2026-01-01", "max_active_runs": 3}
        )
    )
    assert kept.pipeline.max_active_runs == 3


def test_the_target_takes_the_other_names_of_a_database(load):
    target = {"type": "SQLServer", "name": "shop", "connection": "env:SHOP_WRITE"}
    assert load(_pipeline(target=target))[0].target.type == "mssql"


def test_the_movements_follow_the_foreign_keys():
    plan = _plan(load_yaml_pipeline(PIPELINE_FILE, ENVIRONMENT_FILE))
    order = [task.id for task in plan.topological_order()]
    tasks = _generate_tasks(plan)
    assert set(tasks) == {"customers", "categories", "orders", "payments"}
    prepare = "PrepareTargetMovement.PrepareTargetPhrase.prepare_target"
    place = {name: order.index(task.id) for name, task in tasks.items()}
    assert order.index(prepare) < min(place.values())
    assert place["customers"] < place["orders"] < place["payments"]
    downstream = plan.downstream_of(plan.select([tasks["customers"].id]))
    assert tasks["payments"].id in downstream
    assert tasks["categories"].id not in downstream


def test_the_params_of_the_tasks():
    plan = _plan(load_yaml_pipeline(PIPELINE_FILE, ENVIRONMENT_FILE))
    params = _generate_tasks(plan)["orders"].spec.params
    # The rows of a table need the ones of the tables it references, and no others.
    assert [m["name"] for m in params["movements"]] == ["customers", "orders"]
    assert params["seed"] == 20261216
    assert params["start_date"] == "2026-01-01T00:00:00"
    assert params["timezone"] == "UTC"
    assert (params["target_type"], params["database"]) == ("mysql", "retail")
    assert params["connection"] == "env:RETAIL_OLTP_WRITE"


def test_one_workflow_per_movement(load):
    settings = {"id": "shop", "start_date": "2026-01-01", "split_by_movement": True}
    loaded = load(_pipeline(table("a"), table("b"), pipeline=settings))
    plans = _plan(loaded)
    assert [plan.dag_id for plan in plans] == ["shop.a", "shop.b"]
    prepare = plans[0].tasks["PrepareTargetMovement.PrepareTargetPhrase.prepare_target"]
    assert [m["name"] for m in prepare.spec.params["movements"]] == ["a"]
    with pytest.raises(ValueError, match="separate workflows cannot wait"):
        load(_pipeline(table(), child("things"), pipeline=settings))


def _without(pipeline: dict, key: str) -> dict:
    return {name: value for name, value in pipeline.items() if name != key}


TARGET = _pipeline()["target"]


@pytest.mark.parametrize(
    ("pipeline", "message"),
    [
        (_pipeline(pipeline={"id": "x"}), "pipeline.start_date is required"),
        (_pipeline(movements=[]), "at least one table"),
        (_without(_pipeline(), "movements"), "movements is required"),
        (_without(_pipeline(), "target"), "target must be a mapping"),
        (_pipeline(tagret=1), "unknown keys tagret"),
        (_pipeline(source={"type": "mysql"}), "this pipeline type has no source"),
        (_pipeline(target={"type": "sqlite"}), "target: name, connection is required"),
        (_pipeline(target={**TARGET, "password": "x"}), "target: unknown keys passw"),
        (_pipeline(target={**TARGET, "name": ""}), "target.name must be a text"),
        (_pipeline(target={**TARGET, "type": "ingres"}), "'ingres' is not one of"),
        (_pipeline(generator={"seed": True}), "seed must be an integer"),
        (_pipeline(generator={"seed": -1}), "seed must be 0 or more"),
        (_pipeline(generator={"locale": 5}), "locale must be a text"),
        (_pipeline(generator=5), "generator must be a mapping"),
        (_pipeline(child("things")), "composition.yaml: .*no movement 'things'"),
        (
            _pipeline(
                table(columns=[column("x", "DECIMAL(50, 2)", {"constant": 1})]),
                target={**TARGET, "type": "mssql"},
            ),
            "Movement things: .*DECIMAL",
        ),
    ],
)
def test_a_pipeline_that_is_refused(load, pipeline, message):
    with pytest.raises(ValueError, match=message):
        load(pipeline)


def test_the_names_of_faker_are_checked_where_it_is_installed(load, monkeypatch):
    pytest.importorskip("faker")
    movement = table(columns=[column("x", "VARCHAR", {"faker": "nmae"})])
    with pytest.raises(ValueError, match="things, column x: Faker has no provider"):
        load(_pipeline(movement))
    monkeypatch.setattr(
        "debussy.pipeline.data_generation.config.find_spec", lambda name: None
    )
    config, _ = load(_pipeline(movement))
    assert dataclasses.replace(config).tables()["things"].columns["x"].options == {
        "provider": "nmae",
        "args": {},
    }


def _listed(rows) -> dict:
    columns = [
        {"name": "area_id", "type": "BIGINT"},
        {"name": "name", "type": "VARCHAR(20)"},
        {"name": "price", "type": "DECIMAL(5, 2)"},
    ]
    return {
        "name": "areas",
        "primary_key": ["area_id"],
        "rows": rows,
        "columns": columns,
    }


def test_the_rows_of_a_csv_file(load, tmp_path):
    text = 'area_id,name,price,weight\n1,"North, upper",1.50,3\n2,,2,1\n'
    (tmp_path / "areas.csv").write_text(text, encoding="utf-8-sig")
    config, _ = load(_pipeline(_listed({"file": "areas.csv"})))
    columns = config.tables()["areas"].columns
    assert columns["area_id"].options["values"] == [1, 2]
    assert columns["name"].options["values"] == ["North, upper", None]
    assert columns["price"].options["values"] == [Decimal("1.50"), Decimal("2.00")]


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ({"path": "x"}, r"rows must be a list, or \{file: rows.csv\}"),
        ({"file": "none.csv"}, "Movement areas: rows: cannot read .*none.csv"),
        ({"file": "empty.csv"}, "rows must be a list with at least one item"),
    ],
)
def test_a_csv_file_that_is_refused(load, tmp_path, rows, message):
    (tmp_path / "empty.csv").write_text("area_id,name,price\n")
    with pytest.raises(ValueError, match=message):
        load(_pipeline(_listed(rows)))
