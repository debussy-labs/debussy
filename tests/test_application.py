"""The use cases, called as an interface other than the CLI does."""

import ast
import datetime as dt
import io
import json
import re
import sqlite3
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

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
    FolderInTheWay,
    MovementNotChosen,
    ProjectNotFound,
    RequestError,
    error_message,
)
from debussy.application.migrate import plan_migration
from debussy.application.new.dialog import ConnectionNotSet, unset_connection
from debussy.application.new.ingestion import _database
from debussy.application.new.pipeline import NewPipeline, create_pipeline
from debussy.application.new.project import choose_folder, create_project
from debussy.application.new.sql_transformation import raw_tables
from debussy.application.pipelines import build_plan, build_plans, validate
from debussy.application.runs import RunRequest, run
from debussy.application.schema import read_movements
from debussy.application.sources import DeclaredKeys, declared_keys
from debussy.core.local import LOCAL_HOME_VARIABLE
from debussy.interface import cli
from debussy.interface.cli.errors import _HINTS, message, option
from debussy.interface.cli.questions import Questions
from debussy.registry import providers
from debussy.routing.resources import MISSING, UNKNOWN, Resource

PACKAGE = Path(application.__file__).parent
FILES = sorted(PACKAGE.rglob("*.py"))
EXAMPLE = Path(__file__).parents[1] / "examples/data_ingestion/sqlite_sakila_ingestion"
ENVIRONMENT = str(EXAMPLE.parents[1] / "environment.yaml")
SPLIT = str(EXAMPLE / "composition_split.yaml")
WHOLE = str(EXAMPLE / "composition.yaml")


#: Commands in the files that a use case writes: their reader has a terminal.
IN_WRITTEN_FILES = (
    "debussy plan <this file> --format sql.",
    "debussy new pipeline my_pipeline --source my_source",
    "debussy run pipelines/my_pipeline/composition.yaml --logical-date 2026-01-01 "
    "--data-interval-end 2026-01-02",
)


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
            text = node.value
            for command in IN_WRITTEN_FILES:
                text = text.replace(command, "")
            yield from re.findall(r"(?<![\w-])--[a-z][\w-]*", text)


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
    check = EnvironmentCheck(Path("environment.yaml"), "test", resources)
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
    # Its message has the names of the options in it.
    assert set(_HINTS) == named - {RequestError}


class Form:
    """A ``Dialog`` with the answers of a form: no terminal, and no options."""

    no_input = False

    def __init__(self, **answers):
        self.answers = answers
        self.shown = []
        self.unset = []

    def answer(self, text, default, choices=()):
        return self.answers.get(text, default)

    def choose(self, text, default, choices, shown=True):
        return self.answers.get(text, default or choices[0])

    def several(self, text, names):
        return [name for name in names if name in self.answers.get(text, names)]

    def require(self, text, *fields):
        for field in fields:
            if field in self.answers:
                return self.answers[field]
        raise RequestError(f"{text}: {{{fields[0]}}}", fields[0])

    def tell(self, text):
        self.shown.append(text)

    warn = tell

    def connection_not_set(self, unset):
        self.unset.append(unset)


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DEBUSSY_ENVIRONMENT_FILE", raising=False)
    form = Form(folder="shop")
    folder = choose_folder(form)
    written = create_project(folder, {"platform": "none"}, form)
    assert [file.as_posix() for file in written] == [
        "shop/environment.yaml",
        "shop/.gitignore",
        "shop/README.md",
    ]
    monkeypatch.chdir(folder)
    return tmp_path / folder


def test_another_interface_writes_a_project_and_a_pipeline(project, capsys):
    form = Form(
        movements="customers",
        columns="name varchar(100)",
        destination_type="mysql",
        connection="shop_db",
    )
    day = dt.date(2026, 1, 1)
    given = NewPipeline("seed", type="synthetic_to_rdbms", start_date=day)
    created = create_pipeline(given, form)
    assert created.files == [created.pipeline]
    assert created.pipeline.parent.name == "seed"
    assert created.start_date == day
    assert [unset.variable for unset in form.unset] == ["DEBUSSY__CONNECTION__SHOP_DB"]
    assert validate(build_plans(str(created.pipeline), None)).ok
    assert capsys.readouterr() == ("", "")
    with pytest.raises(FileInTheWay):
        create_pipeline(given, form)
    assert create_pipeline(replace(given, overwrite=True), form) == created


def test_the_use_case_names_the_field_and_the_cli_its_option(project):
    given = NewPipeline("x", type="rdbms_ingestion", from_pipeline=("raw",))
    with pytest.raises(RequestError) as error:
        create_pipeline(given, Form())
    assert str(error.value) == "from_pipeline is not for rdbms_ingestion"
    assert error.value.fields == ("from_pipeline",)
    assert message(error.value) == "--from-pipeline is not for rdbms_ingestion"


def test_a_source_that_is_not_set(project):
    given = NewPipeline("x", type="rdbms_ingestion", source="shop_db")
    with pytest.raises(ConnectionNotSet) as error:
        create_pipeline(given, Form())
    assert str(error.value) == "The connection shop_db is not set"
    assert "DEBUSSY__CONNECTION__SHOP_DB" in message(error.value)


def test_a_secret_uri_is_not_a_variable_to_set():
    assert unset_connection("env:SHOP_DB", "{}") is None


def test_a_source_connection_with_no_database():
    form = Form()
    request = SimpleNamespace(dialog=form, name="x")
    with pytest.raises(ApplicationError, match='"database" in the connection'):
        _database("mysql", {}, request)
    form.answers["Source database's name"] = "shop"
    assert _database("mysql", {}, request) == "shop"


def test_a_source_with_repeated_names_and_a_type_to_choose(project, monkeypatch):
    file = project / "shop.db"
    monkeypatch.setenv(
        "DEBUSSY__CONNECTION__SHOP_DB",
        json.dumps({"type": "sqlite", "path": str(file)}),
    )
    with closing(sqlite3.connect(file)) as connection:
        connection.execute("CREATE TABLE places (id INTEGER, spot GEOMETRY)")
    given = NewPipeline("x", type="rdbms_ingestion", source="shop_db")
    with pytest.raises(ApplicationError, match="More than one table is named places"):
        create_pipeline(replace(given, tables=("places", "main.places")), Form())
    form = Form()
    created = create_pipeline(replace(given, tables=("places",)), form)
    assert len(created.files) == 2
    assert "places.spot is written as" in form.shown[0]


def test_a_reverse_etl_from_a_warehouse_with_no_sql(project, monkeypatch):
    module = "debussy.application.new.reverse_etl.declared"
    monkeypatch.setattr(module, lambda name: {"other": {}})
    given = NewPipeline("x", type="reverse_etl_warehouse_to_rdbms")
    with pytest.raises(ApplicationError, match="a reverse ETL is written for other"):
        create_pipeline(given, Form())


def test_a_raw_table_is_of_an_ingestion(project):
    form = Form(movements="a", columns="b int", destination_type="mysql")
    form.answers["connection"] = "shop_db"
    seed = create_pipeline(NewPipeline("seed", type="synthetic_to_rdbms"), form)
    request = SimpleNamespace(environment_file="environment.yaml")
    with pytest.raises(ApplicationError, match="is not an ingestion"):
        raw_tables(request, seed.pipeline)


def test_a_project_in_the_place_of_a_file(tmp_path):
    (tmp_path / "file").touch()
    with pytest.raises(ApplicationError, match="is not a folder"):
        create_project(tmp_path / "file", {}, Form())


def test_no_project_and_a_folder_with_files(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DEBUSSY_ENVIRONMENT_FILE", raising=False)
    with pytest.raises(ProjectNotFound) as error:
        create_pipeline(NewPipeline("x"), Form())
    assert "debussy" not in str(error.value)
    assert message(error.value).endswith(". debussy new project creates one")
    (tmp_path / "notes.txt").touch()
    with pytest.raises(FolderInTheWay) as error:
        create_project(tmp_path, {}, Form())
    assert message(error.value).endswith("is not empty: pass --force to write in it")


def test_every_field_of_a_request_has_an_option():
    parser = cli.make_parser()
    command = ["new", "pipeline", "x", "--movement", "m"]
    fields = set()
    for file in (PACKAGE / "new").glob("*.py"):
        for node in ast.walk(ast.parse(file.read_text(encoding="utf-8"))):
            if (
                isinstance(node, ast.Call)
                and "RequestError" in ast.dump(node.func)
                or isinstance(node, ast.Call)
                and "'require'" in ast.dump(node.func)
            ):
                fields |= {
                    a.value for a in node.args[1:] if isinstance(a, ast.Constant)
                }
    fields.remove("folder")  # an argument, of a new project
    assert {"movements", "columns", "schema", "from_vault"} <= fields
    for field in fields:
        value = "1" if field in ("rows", "per_day") else "x"
        parser.parse_args([*command, option(field), value])


def test_a_choice_that_is_not_one_ends_a_command_that_asks_nothing(capsys):
    questions = Questions(input, no_input=True)
    with pytest.raises(ApplicationError, match="'c' is not one of a, b"):
        questions.choose("Letter", "c", ("a", "b"))
    assert questions.several("Tables", ["a", "b"]) == ["a", "b"]
    questions.warn("careful")
    assert capsys.readouterr().err == "debussy: warning: careful\n"


def test_every_name_of_a_list_is_the_default():
    questions = Questions(lambda text: "", out=io.StringIO())
    assert questions.several("Tables", ["a", "b"]) == ["a", "b"]
