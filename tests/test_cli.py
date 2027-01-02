"""The ``debussy`` command."""

import argparse
import io
import json
import re
import sqlite3
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from debussy.application.environment import find_environment_file
from debussy.application.new.dialog import unset_connection
from debussy.interface import cli
from debussy.interface.cli import errors, main, parse_datetime, parse_param

REPO_ROOT = Path(__file__).resolve().parents[1]
DEMO = str(REPO_ROOT / "tests/resource/local_pipeline.py") + ":pipeline"
BIGQUERY_INCR = str(
    REPO_ROOT / "examples/data_ingestion/bigquery_ingestion_incr/composition.yaml"
)
DBT_EXAMPLE = str(
    REPO_ROOT / "examples/data_transformation/sakila_transformation/composition.yaml"
)


def run_cli(*argv):
    out = io.StringIO()
    code = main(list(argv), out=out)
    return code, out.getvalue()


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DEBUSSY__PROJECT", "p")
    monkeypatch.delenv("DEBUSSY__DAGS_FOLDER", raising=False)
    monkeypatch.setattr(sys, "path", [*sys.path])


def test_validate_a_pipeline_that_runs_locally():
    code, out = run_cli("validate", DEMO)
    assert code == 0
    assert out == "demo: valid, 3 tasks can run locally\n"


def test_validate_json():
    code, out = run_cli("validate", DEMO, "--json")
    assert code == 0
    assert json.loads(out) == {
        "ok": True,
        "workflows": [{"id": "demo", "ok": True, "tasks": 3, "problems": []}],
    }


def test_plan_prints_the_tasks_in_order():
    code, out = run_cli("plan", DEMO)
    assert code == 0
    lines = out.splitlines()
    assert lines[0] == "Pipeline demo: 3 tasks"
    assert lines[1].startswith("1. Demo.Hello.Greet.greet  [")
    assert lines[1].endswith("greet]")
    assert lines[2].startswith("2. Demo.Hello.Greet.shout  [")
    assert lines[2].endswith("shout]  (after 1)")
    assert lines[3].startswith("3. Demo.Hello.Stamp.path  [")
    assert len(lines) == 4


def test_plan_json():
    code, out = run_cli("plan", DEMO, "--json")
    data = json.loads(out)
    assert code == 0
    assert data["dag_id"] == "demo"
    assert [task["id"] for task in data["tasks"]] == [
        "Demo.Hello.Greet.greet",
        "Demo.Hello.Greet.shout",
        "Demo.Hello.Stamp.path",
    ]
    assert data["problems"] == []


def test_run_writes_a_summary(tmp_path):
    code, out = run_cli(
        "run",
        DEMO,
        "--logical-date",
        "2026-11-26",
        "--param",
        "name=debussy",
        "--param",
        "fail=no",
        "--run-id",
        "r:1",
        "-q",
    )
    assert code == 0, out
    summary_path = tmp_path / ".debussy/local/runs/demo/r-1.json"
    assert (
        f"demo: success (3 success). Summary: {Path('.debussy/local/runs/demo/r-1.json')}"
        in out
    )
    summary = json.loads(summary_path.read_text())
    assert summary["run_id"] == "r:1"
    assert summary["params"] == {"name": "debussy", "fail": "no"}
    assert summary["tasks"][1]["result"] == "HELLO DEBUSSY 2026-11-26"


def test_a_pipeline_uses_python_functions_of_the_root(tmp_path, monkeypatch):
    pytest.importorskip("faker")
    path = tmp_path / "orders.db"
    monkeypatch.setenv("ORDERS_WRITE_CONNECTION", json.dumps({"path": str(path)}))
    example = "data_generation/sqlite_orders_generation/composition.yaml"
    interval = ["--data-interval-start=2026-01-01", "--data-interval-end=2026-01-02"]
    pipeline = str(REPO_ROOT / "examples" / example)
    status, out = run_cli("run", pipeline, "--root", str(REPO_ROOT), *interval)
    assert status == 0, out
    with sqlite3.connect(path) as connection:
        rows = connection.execute(
            "SELECT code, order_id, created_at, deliver_on FROM orders"
        ).fetchall()
    assert len(rows) > 2000
    for code, number, created, delivery in rows:
        day = created[:10]
        assert code == f"ORD-{day.replace('-', '')}-{number:06d}"
        assert delivery > day


def test_run_failure(tmp_path):
    summary = tmp_path / "out.json"
    code, out = run_cli(
        "run",
        DEMO,
        "--param",
        "name=x",
        "--param",
        "fail=yes",
        "--summary",
        str(summary),
        "-q",
    )
    assert code == 1
    assert "demo: failed (1 failed, 1 success, 1 upstream_failed)" in out
    assert "Demo.Hello.Greet.shout: RuntimeError: asked to fail" in out
    assert json.loads(summary.read_text())["state"] == "failed"


def test_yaml_pipelines():
    code, out = run_cli("validate", BIGQUERY_INCR, "--root", str(REPO_ROOT))
    assert code == 0
    assert out == "bigquery_ingestion_incr: valid, 7 tasks can run locally\n"

    code, out = run_cli("plan", BIGQUERY_INCR, "--root", str(REPO_ROOT))
    assert code == 0
    assert "Pipeline bigquery_ingestion_incr: 7 tasks" in out
    assert "[warehouse.load]" in out


def test_the_dbt_example_validates_locally():
    code, out = run_cli("validate", DBT_EXAMPLE, "--root", str(REPO_ROOT))
    assert code == 0
    assert out == "sakila_transformation: valid, 4 tasks can run locally\n"


def test_yaml_pipeline_with_actions_missing_locally(monkeypatch):
    from debussy.orchestrator.local.actions import actions

    # An action no local implementation has: dbt.run, taken out of the registry.
    monkeypatch.delitem(actions._actions, "dbt.run")
    code, out = run_cli("validate", DBT_EXAMPLE, "--root", str(REPO_ROOT))
    assert code == 1
    assert "sakila_transformation: 1 problem(s)" in out
    assert "no local implementation of action 'dbt.run'" in out

    code, out = run_cli("validate", DBT_EXAMPLE, "--root", str(REPO_ROOT), "--json")
    assert code == 1
    result = json.loads(out)
    (workflow,) = result["workflows"]
    assert (result["ok"], workflow["ok"]) == (False, False)
    (problem,) = workflow["problems"]
    assert problem["task_id"].endswith("dbt_run")
    assert "no local implementation of action 'dbt.run'" in problem["message"]

    code, out = run_cli("plan", DBT_EXAMPLE, "--root", str(REPO_ROOT))
    assert code == 0
    assert "Cannot run locally (1 problem(s))" in out

    code, out = run_cli("run", DBT_EXAMPLE, "--root", str(REPO_ROOT), "-q")
    assert code == 1
    assert "cannot run 'sakila_transformation'" in out


def test_load_errors_exit_with_2(capsys, tmp_path):
    assert run_cli("validate", "missing.yaml", "--json") == (2, "")  # no JSON
    assert "No such file: missing.yaml" in capsys.readouterr().err

    assert run_cli("plan", "missing.yaml")[0] == 2
    assert "No such file: missing.yaml" in capsys.readouterr().err

    pipeline = tmp_path / "p.yaml"
    pipeline.write_text("composition_type: bigquery_ingestion\n")
    assert run_cli("plan", str(pipeline))[0] == 2
    assert "No environment.yaml found" in capsys.readouterr().err

    assert run_cli("plan", "nomodule_xyz:thing")[0] == 2
    assert run_cli("plan", "missing.py:thing")[0] == 2


def test_find_environment_file(tmp_path):
    (tmp_path / "environment.yaml").write_text("project: p\n")
    nested = tmp_path / "a" / "b"
    nested.mkdir(parents=True)
    pipeline = nested / "p.yaml"
    pipeline.write_text("")

    assert find_environment_file(pipeline) == (tmp_path / "environment.yaml").resolve()


def test_parse_param():
    assert parse_param("n=3") == ("n", 3)
    assert parse_param("flag=true") == ("flag", True)
    assert parse_param("ratio=0.5") == ("ratio", 0.5)
    assert parse_param("answer=no") == ("answer", "no")
    assert parse_param("s=a b") == ("s", "a b")
    assert parse_param("empty=") == ("empty", "")
    assert parse_param("d={a: 1}") == ("d", "{a: 1}")
    with pytest.raises(argparse.ArgumentTypeError):
        parse_param("novalue")


def test_parse_datetime():
    assert parse_datetime("2026-11-26") == datetime(2026, 11, 26, tzinfo=UTC)
    assert (
        parse_datetime("2026-11-26T03:00:00-03:00").utcoffset().total_seconds()
        == -10800
    )
    with pytest.raises(argparse.ArgumentTypeError):
        parse_datetime("yesterday")


def test_version(capsys):
    with pytest.raises(SystemExit) as exit_:
        main(["--version"])
    assert exit_.value.code == 0
    assert capsys.readouterr().out.strip()


def test_resume_reruns_what_failed_with_the_same_run_start(tmp_path):
    """Issue #35: a partial reprocessing keeps run_start, so paths
    built from it point at the files of the original run."""
    first = tmp_path / "first.json"
    code, _ = run_cli(
        "run",
        DEMO,
        "--param",
        "name=x",
        "--param",
        "fail=yes",
        "--summary",
        str(first),
        "-q",
    )
    assert code == 1
    original = json.loads(first.read_text())

    code, out = run_cli(
        "run",
        DEMO,
        "--resume",
        str(first),
        "--param",
        "name=x",
        "--param",
        "fail=no",
        "-q",
    )

    assert code == 0, out
    resumed = json.loads(first.read_text())  # updated in place
    tasks = {task["task_id"]: task for task in resumed["tasks"]}
    assert resumed["state"] == "success"
    assert resumed["run_id"] == original["run_id"]
    assert resumed["run_start"] == original["run_start"]
    assert resumed["params"] == {"name": "x", "fail": "no"}
    # greet kept its earlier result and was not run again.
    assert tasks["Demo.Hello.Greet.greet"] == original["tasks"][0]
    assert tasks["Demo.Hello.Greet.shout"]["result"].startswith("HELLO X ")
    assert tasks["Demo.Hello.Stamp.path"]["result"] == (
        f"landing/_ingestion_ts={datetime.fromisoformat(original['run_start'])}"
    )

    code, out = run_cli("run", DEMO, "--resume", str(first))
    assert code == 0
    assert "nothing to run" in out


def test_only_and_from(tmp_path):
    summary = tmp_path / "s.json"
    code, out = run_cli(
        "run", DEMO, "--only", "*.path", "--summary", str(summary), "-q"
    )
    assert code == 0, out
    states = [task["state"] for task in json.loads(summary.read_text())["tasks"]]
    assert states == ["skipped", "skipped", "success"]

    code, out = run_cli(
        "run",
        DEMO,
        "--from",
        "Demo.Hello.Greet.shout",
        "--param",
        "fail=no",
        "--summary",
        str(summary),
        "-q",
    )
    assert code == 0, out
    states = [task["state"] for task in json.loads(summary.read_text())["tasks"]]
    assert states == ["skipped", "success", "success"]


def test_resume_rejects_what_belongs_to_the_earlier_run(tmp_path, capsys):
    first = tmp_path / "first.json"
    run_cli(
        "run",
        DEMO,
        "--param",
        "name=x",
        "--param",
        "fail=yes",
        "--summary",
        str(first),
        "-q",
    )
    assert (
        run_cli("run", DEMO, "--resume", str(first), "--logical-date", "2026-01-01")[0]
        == 2
    )
    assert run_cli("run", DEMO, "--resume", str(tmp_path / "missing.json"))[0] == 2
    assert run_cli("run", DEMO, "--resume", str(first), "--run-id", "other")[0] == 2
    summary = json.loads(first.read_text())
    first.write_text(json.dumps({**summary, "dag_id": "another"}))
    assert run_cli("run", DEMO, "--resume", str(first))[0] == 2
    assert "is a run of 'another', not" in capsys.readouterr().err
    assert run_cli("run", DEMO, "--only", "nothing-matches")[0] == 2


@pytest.mark.parametrize("flag", ["-h", "--help"])
def test_help_flags_show_the_commands(flag, capsys):
    with pytest.raises(SystemExit) as exit_info:
        cli.main([flag])
    assert exit_info.value.code == 0
    out = capsys.readouterr().out
    commands = re.findall(r"^    ([a-z]+) ", out, re.MULTILINE)
    assert commands == [
        *("init", "env", "new", "connection", "schema"),
        *("plan", "validate", "run", "migrate"),
    ]


@pytest.mark.parametrize("flag", ["-v", "--version"])
def test_version_flags_show_the_version(flag, capsys):
    from debussy import __version__

    with pytest.raises(SystemExit) as exit_info:
        cli.main([flag])
    assert exit_info.value.code == 0
    assert capsys.readouterr().out.strip() == f"debussy {__version__}"


def test_no_command_shows_the_commands():
    out = io.StringIO()
    assert cli.main([], out=out) == cli.EXIT_OK
    assert "COMMAND" in out.getvalue()


def test_local_runs_in_the_local_home(tmp_path, monkeypatch):
    """--local points storage and the warehouse at the local home, which
    DEBUSSY__LOCAL__HOME moves; the summary goes to its runs folder."""
    from debussy.provider.cloud import nocloud

    home = tmp_path / "home"
    monkeypatch.setenv("DEBUSSY__LOCAL__HOME", str(home))
    monkeypatch.setenv(nocloud.STORAGE_ROOT_VARIABLE, "")  # restored after
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, "")
    code, out = run_cli(
        "run",
        DEMO,
        "--local",
        "--param",
        "name=x",
        "--param",
        "fail=no",
        "--run-id",
        "r1",
        "-q",
    )
    assert code == 0, out
    assert nocloud.storage_root() == home / "data/storage"
    assert nocloud.warehouse_path() == home / "data/warehouse.duckdb"
    assert (home / "runs/demo/r1.json").exists()


def test_explicit_paths_win_over_local(tmp_path, monkeypatch):
    from debussy.provider.cloud import nocloud

    monkeypatch.setenv(nocloud.STORAGE_ROOT_VARIABLE, "")
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, "")
    code, out = run_cli(
        "run",
        DEMO,
        "--local",
        "--warehouse",
        "dw.duckdb",
        "--param",
        "name=x",
        "--param",
        "fail=no",
        "-q",
    )
    assert code == 0, out
    assert nocloud.storage_root() == tmp_path / ".debussy/local/data/storage"
    assert nocloud.warehouse_path() == tmp_path / "dw.duckdb"


def test_plan_tree_nests_the_groups_and_numbers_the_tasks():
    code, out = run_cli("plan", DEMO, "--format", "tree")
    assert code == 0
    lines = out.splitlines()
    assert lines[0] == "Pipeline demo: 3 tasks"
    assert lines[1] == "└── Demo (movement)"
    assert lines[2] == "    └── Hello (phrase)"
    assert lines[3] == "        ├── Greet (motif)"
    assert lines[4].startswith("        │   ├── 1. greet  [")
    # A task that only follows the line above it shows no "after".
    assert lines[5].startswith("        │   └── 2. shout  [")
    assert "after" not in lines[5]
    assert lines[6] == "        └── Stamp (motif)"
    assert lines[7].startswith("            └── 3. path  [")
    assert len(lines) == 8


def test_plan_mermaid_draws_groups_as_subgraphs():
    code, out = run_cli("plan", DEMO, "--format", "mermaid")
    assert code == 0
    lines = out.splitlines()
    assert lines[:5] == [
        "---",
        "config:",
        "  flowchart:",
        "    wrappingWidth: 600",
        "---",
    ]
    assert lines[5] == "flowchart LR"
    assert '  subgraph g1["Demo (movement)"]' in lines
    assert "    direction LR" in lines
    assert any(line.strip().startswith('t1("1. greet<br/>') for line in lines)
    assert "  t1 --> t2" in lines
    assert sum(line.strip().startswith("subgraph") for line in lines) == sum(
        line.strip() == "end" for line in lines
    )


def test_plan_dot_draws_groups_as_clusters():
    code, out = run_cli("plan", DEMO, "--format", "dot")
    assert code == 0
    assert out.startswith('digraph "demo" {\n')
    assert out.rstrip().endswith("}")
    assert "subgraph cluster_1 {" in out
    assert 'label="Demo (movement)";' in out
    assert "t1 -> t2;" in out
    assert out.count("{") == out.count("}")


def test_plan_json_flag_is_the_json_format():
    assert run_cli("plan", DEMO, "--json") == run_cli("plan", DEMO, "--format", "json")


def test_graph_labels_escape_quotes():
    from debussy.interface.cli.graph import render_dot, render_mermaid

    data = {
        "dag_id": 'say "hi"',
        "groups": {"M": {"kind": "movement", "parent": None}},
        "tasks": [
            {
                "id": 'M.a"b',
                "group": "M",
                "action": "x",
                "upstream": [],
                "always_run": False,
            }
        ],
    }
    assert 'digraph "say \\"hi\\""' in render_dot(data)
    assert "a#quot;b" in render_mermaid(data)


@pytest.mark.parametrize(
    ("windows", "command"),
    [
        (False, """  export DEBUSSY__CONNECTION__SHOP='{"type": "mysql"}'"""),
        (True, """  $env:DEBUSSY__CONNECTION__SHOP = '{"type": "mysql"}'"""),
    ],
)
def test_the_command_that_sets_a_connection(monkeypatch, windows, command):
    monkeypatch.setattr(errors, "WINDOWS", windows)
    unset = unset_connection("shop", '{"type": "mysql"}')
    assert errors.set_command(unset) == command


@pytest.mark.parametrize(("windows", "encoding"), [(True, "utf-8"), (False, "cp1252")])
def test_the_output_to_a_file_is_utf_8_on_windows(monkeypatch, windows, encoding):
    monkeypatch.setattr(cli, "WINDOWS", windows)
    for name in ("stdout", "stderr"):
        stream = io.TextIOWrapper(io.BytesIO(), encoding="cp1252")
        monkeypatch.setattr(sys, name, stream)
    cli._write_utf_8()
    assert (sys.stdout.encoding, sys.stderr.encoding) == (encoding, encoding)
