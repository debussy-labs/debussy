"""``pipeline.split_by_movement``: one workflow per movement."""

import io
import json
import sqlite3
from pathlib import Path

import pytest

from debussy.core.config.pipeline import ConfigPipeline
from debussy.interface.cli import main

REPO_ROOT = Path(__file__).resolve().parents[1]
FOLDER = REPO_ROOT / "examples/data_ingestion/sqlite_sakila_ingestion"
SPLIT = str(FOLDER / "composition_split.yaml")
SINGLE = str(FOLDER / "composition.yaml")
IDS = [
    "sqlite_sakila_ingestion_split.film_actor",
    "sqlite_sakila_ingestion_split.actor",
]
WINDOW = ("--logical-date", "2006-02-15", "--data-interval-end", "2006-02-16")


def run_cli(*argv):
    out = io.StringIO()
    code = main(list(argv), out=out)
    return code, out.getvalue()


@pytest.fixture(autouse=True)
def local_home(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DEBUSSY__PROJECT", "p")
    monkeypatch.delenv("DEBUSSY__DAGS_FOLDER", raising=False)
    home = tmp_path / "home"
    monkeypatch.setenv("DEBUSSY__LOCAL__HOME", str(home))
    source = tmp_path / "sakila.db"
    with sqlite3.connect(source) as connection:
        connection.executescript((FOLDER / "sakila.sql").read_text())
    monkeypatch.setenv("SQLITE_SAKILA_CONNECTION", json.dumps({"path": str(source)}))
    return home


def test_the_key_is_read_and_not_passed_to_the_orchestrator():
    pipeline = ConfigPipeline.from_dict({"id": "p", "split_by_movement": True})
    assert pipeline.split_by_movement is True
    assert "split_by_movement" not in pipeline.neutral()
    assert ConfigPipeline.from_dict({"id": "p"}).split_by_movement is False


def test_the_key_must_be_a_boolean():
    with pytest.raises(TypeError, match="split_by_movement"):
        ConfigPipeline.from_dict({"id": "p", "split_by_movement": "yes"})


def test_validate_checks_every_movement():
    code, out = run_cli("validate", SPLIT)
    assert code == 0
    assert out.splitlines() == [f"{id_}: valid, 8 tasks can run locally" for id_ in IDS]


def test_plan_json_lists_one_plan_per_movement():
    code, out = run_cli("plan", SPLIT, "--json")
    assert code == 0
    assert [plan["dag_id"] for plan in json.loads(out)] == IDS


def test_plan_of_one_movement():
    for movement in ("actor", IDS[1]):
        code, out = run_cli("plan", SPLIT, "--movement", movement, "--json")
        assert code == 0
        assert json.loads(out)["dag_id"] == IDS[1]


def test_run_runs_every_movement(local_home):
    duckdb = pytest.importorskip("duckdb")
    code, out = run_cli("run", SPLIT, *WINDOW, "--local")
    assert code == 0, out
    assert [line.split(":")[0] for line in out.splitlines()] == IDS
    warehouse = duckdb.connect(str(local_home / "data/warehouse.duckdb"))
    count = "SELECT count(*) FROM debussy_raw.sqlite_sakila_{}"
    assert warehouse.execute(count.format("film_actor")).fetchone() == (5,)
    assert warehouse.execute(count.format("actor")).fetchone() == (3,)


def test_resume_picks_the_movement_of_the_summary(local_home):
    pytest.importorskip("duckdb")
    code, out = run_cli("run", SPLIT, *WINDOW, "--local", "--movement", "actor")
    assert code == 0, out
    summary = next((local_home / "runs" / IDS[1]).glob("*.json"))
    code, out = run_cli("run", SPLIT, "--local", "--resume", str(summary))
    assert code == 0
    assert out == f"{IDS[1]}: nothing to run, every task already succeeded\n"


def test_partial_runs_need_a_movement(capsys):
    code, _ = run_cli("run", SPLIT, *WINDOW, "--local", "--only", "*.begin_dag")
    assert code == 2
    assert "pick one with --movement" in capsys.readouterr().err


def test_unknown_movement(capsys):
    code, _ = run_cli("plan", SPLIT, "--movement", "nope")
    assert code == 2
    assert "its movements: film_actor, actor" in capsys.readouterr().err


def test_movement_needs_a_split_pipeline(capsys):
    code, _ = run_cli("plan", SINGLE, "--movement", "film_actor")
    assert code == 2
    assert "is one workflow" in capsys.readouterr().err


def _logged_movements(plan):
    (task,) = [task for task in plan.tasks.values() if task.spec.name == "log_input"]
    return [
        movement.name for movement in task.spec.params["config"].movements_parameters
    ]


def test_each_workflow_logs_only_its_movement():
    from debussy.application.pipelines import build_plans

    plans = build_plans(SPLIT, None)
    assert [_logged_movements(plan) for plan in plans] == [["film_actor"], ["actor"]]
    (single,) = build_plans(SINGLE, None)
    assert _logged_movements(single) == ["film_actor"]
