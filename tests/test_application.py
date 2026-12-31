"""The use cases, called as an interface other than the CLI does."""

import ast
import json
import re
from pathlib import Path

import pytest

from debussy import application
from debussy.application import pipelines
from debussy.application.environment import (
    EnvironmentCheck,
    check_can_write,
    create_missing,
    new_environment,
    project_environment_file,
)
from debussy.application.errors import (
    ApplicationError,
    EnvironmentNotFound,
    FileInTheWay,
    MovementNotChosen,
    error_message,
)
from debussy.application.migrate import plan_migration
from debussy.application.pipelines import build_plan, build_plans, validate
from debussy.application.runs import RunRequest, run
from debussy.application.schema import read_movements
from debussy.application.sources import DeclaredKeys, declared_keys
from debussy.cli.errors import _HINTS, message
from debussy.core.local import LOCAL_HOME_VARIABLE
from debussy.registry import providers
from debussy.routing.resources import MISSING, UNKNOWN, Resource

PACKAGE = Path(application.__file__).parent
FILES = sorted(PACKAGE.rglob("*.py"))
EXAMPLE = Path(__file__).parents[1] / "examples/data_ingestion/sqlite_sakila_ingestion"
ENVIRONMENT = str(EXAMPLE.parents[1] / "environment.yaml")
SPLIT = str(EXAMPLE / "composition_split.yaml")
WHOLE = str(EXAMPLE / "composition.yaml")


def _of_a_terminal(tree: ast.Module):
    """What only a terminal has: its functions, its streams, its options in a text."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id in ("print", "input"):
                yield f"{node.func.id}()"
        elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            if node.value.id == "sys" and node.attr in ("stdin", "stdout", "stderr"):
                yield f"sys.{node.attr}"
        elif isinstance(node, ast.Import | ast.ImportFrom):
            names = [alias.name for alias in node.names]
            yield from {"argparse", "getpass"} & {*names, getattr(node, "module", "")}
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            yield from re.findall(r"(?<![\w-])--[a-z][\w-]*", node.value)


@pytest.mark.parametrize("file", FILES, ids=lambda f: str(f.relative_to(PACKAGE)))
def test_no_use_case_knows_the_terminal(file):
    assert not list(_of_a_terminal(ast.parse(file.read_text(encoding="utf-8"))))


@pytest.mark.parametrize(
    "code",
    [
        "print('x')",
        "input()",
        "import argparse",
        "from argparse import ArgumentParser",
        "import sys\nsys.stderr.write('x')",
        "raise ValueError('pass --force')",
    ],
)
def test_what_a_use_case_cannot_do(code):
    assert list(_of_a_terminal(ast.parse(code)))


def test_a_run_gives_one_outcome_per_movement(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(tmp_path))
    monkeypatch.setenv(LOCAL_HOME_VARIABLE, str(tmp_path / "home"))
    # ``run`` sets them; this puts them back after the test.
    monkeypatch.setenv(providers.local().STORAGE_ROOT_VARIABLE, "")
    monkeypatch.setenv(providers.local().WAREHOUSE_VARIABLE, "")
    request = RunRequest(SPLIT, ENVIRONMENT, local=True)
    outcomes = list(run(request))
    ids = [plan.dag_id for plan in build_plans(SPLIT, ENVIRONMENT)]
    assert [outcome.id for outcome in outcomes] == ids
    for outcome in outcomes:  # there is no source database
        assert not outcome.ok
        assert outcome.failed
        assert json.loads(outcome.summary.read_text())["dag_id"] == outcome.id


def test_a_part_of_a_split_pipeline_needs_its_movement():
    with pytest.raises(MovementNotChosen):
        list(run(RunRequest(SPLIT, ENVIRONMENT, only=("*",))))
    with pytest.raises(MovementNotChosen) as error:
        build_plan(SPLIT, ENVIRONMENT)
    assert message(error.value).endswith("per movement; pick one with --movement")


def test_a_target_that_names_no_pipeline(tmp_path, monkeypatch):
    file = tmp_path / "pipelines.py"
    file.write_text("config = 1\n")
    with pytest.raises(ApplicationError, match="defines no 'other'"):
        build_plans(f"{file}:other", None)
    with pytest.raises(ApplicationError, match="Expected a YAML file"):
        build_plans("config", None)
    monkeypatch.setattr(pipelines, "build_workflow", lambda *args: [])
    with pytest.raises(ApplicationError, match="did not build a pipeline"):
        build_plans(WHOLE, ENVIRONMENT)


def test_a_validation_is_data():
    data = validate(build_plans(WHOLE, ENVIRONMENT)).to_dict()
    assert data["ok"] is True
    assert [workflow["problems"] for workflow in data["workflows"]] == [[]]


def test_a_source_that_cannot_be_read_is_data(monkeypatch, tmp_path):
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(tmp_path))
    monkeypatch.setenv(
        "SQLITE_SAKILA_CONNECTION",
        json.dumps({"type": "sqlite", "path": str(tmp_path / "nope.db")}),
    )
    declared = declared_keys(Path(WHOLE), Path(ENVIRONMENT))
    assert list(declared.tables.values()) == ["film_actor"]
    assert declared.keys == {}
    assert "does not exist" in declared.error


def test_a_pipeline_with_no_source_declares_no_key(tmp_path):
    file = tmp_path / "composition.yaml"
    file.write_text(
        "composition_type: rdbms_ingestion\nname: x\npipeline: {id: x}\nmovements: []\n"
    )
    assert declared_keys(file, Path(ENVIRONMENT)) == DeclaredKeys({}, {})
    with pytest.raises(ApplicationError, match="source.connection are required"):
        read_movements(file, ENVIRONMENT)


def test_a_new_environment_asks_what_was_not_given():
    asked = {}

    def ask(question, default):
        asked[question.key] = default
        return default

    environment = new_environment({"platform": "none"}, ask)
    assert "platform" not in environment
    assert asked
    assert "platform" not in asked


def test_create_missing_goes_on_after_a_failure():
    def denied():
        raise PermissionError("no access")

    created = []
    resources = [
        Resource("bucket", "a", [], None, denied, state=MISSING),
        Resource("bucket", "b", [], None, None, state=MISSING),
        Resource("bucket", "c", [], None, lambda: created.append("c"), state=MISSING),
        Resource("bucket", "d", [], None, None, state=UNKNOWN),
    ]
    check = EnvironmentCheck(Path("environment.yaml"), resources)
    assert not check.ok
    assert [(r.name, error) for r, error in create_missing(check)] == [
        ("a", "PermissionError: no access"),
        ("b", "Debussy cannot create it, create it yourself"),
        ("c", None),
    ]
    assert created == ["c"]


def test_a_migration_changes_nothing_until_it_is_applied(tmp_path):
    file = tmp_path / "query.sql"
    file.write_text("SELECT '${DEBUSSY_CONCERT__X}'")
    migration = plan_migration([tmp_path])
    assert [changed.path for changed in migration.changed] == [file]
    assert "CONCERT" in file.read_text()
    migration.apply()
    assert file.read_text() == "SELECT '${DEBUSSY__X}'"
    assert not plan_migration([tmp_path]).changed


def test_the_messages_name_no_option_but_the_cli_adds_it(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DEBUSSY_ENVIRONMENT_FILE", raising=False)
    with pytest.raises(EnvironmentNotFound) as error:
        project_environment_file(None)
    assert "--env" not in error_message(error.value)
    assert "pass --env" in message(error.value)
    with pytest.raises(FileInTheWay) as error:
        check_can_write(tmp_path)
    assert error_message(error.value) == f"{tmp_path} exists"
    assert message(error.value).endswith("pass --force to overwrite it")
    check_can_write(tmp_path, overwrite=True)


def test_every_error_with_a_name_has_a_hint():
    named = {
        error
        for error in ApplicationError.__subclasses__()
        if error.__module__ == ApplicationError.__module__
    }
    assert set(_HINTS) == named
