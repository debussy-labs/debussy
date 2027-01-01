"""The local ``dbt.run`` action, with a fake dbt and, when installed, dbt-duckdb."""

import importlib.util
import json
import os
import subprocess
import sys
import textwrap
from datetime import UTC, datetime
from pathlib import Path

import pytest

from debussy.core.contracts.tasks import RunContext
from debussy.core.local import WINDOWS
from debussy.engine.dbt import run as dbt_run
from debussy.orchestrator.local.actions import actions

CONTEXT = RunContext(
    logical_date=datetime(2022, 1, 1, tzinfo=UTC),
    run_id="r1",
    dag_id="sakila",
)

#: A dbt that records its arguments, folder and environment, prints two lines
#: and exits with $FAKE_DBT_EXIT. With $FAKE_DBT_SLEEP it waits instead (and,
#: with $FAKE_DBT_IGNORE_INT, ignores SIGINT).
FAKE_DBT = """\
#!{python}
import json, os, signal, sys, time
record = os.environ["FAKE_DBT_RECORD"]
with open(record, "w") as handle:
    json.dump({{"argv": sys.argv[1:], "cwd": os.getcwd(), "pid": os.getpid(),
               "env": {{k: v for k, v in os.environ.items() if k.startswith("DBT_")}}}},
              handle)
print("Running with dbt=fake", flush=True)
if os.environ.get("FAKE_DBT_SLEEP"):
    if os.environ.get("FAKE_DBT_IGNORE_INT"):
        signal.signal(signal.SIGINT, signal.SIG_IGN)
    time.sleep(60)
print("Done.", flush=True)
sys.exit(int(os.environ.get("FAKE_DBT_EXIT", "0")))
"""


@pytest.fixture
def fake_dbt(tmp_path, monkeypatch):
    script = tmp_path / "bin" / "dbt"
    script.parent.mkdir()
    script.write_text(FAKE_DBT.format(python=sys.executable))
    script.chmod(0o755)
    if WINDOWS:  # it does not read the first line of a script
        command = script.with_suffix(".cmd")
        command.write_text(f'@"{sys.executable}" "{script}" %*\n')
        script = command
    monkeypatch.setenv("FAKE_DBT_RECORD", str(tmp_path / "record.json"))
    monkeypatch.setenv("DEBUSSY__LOCAL__HOME", str(tmp_path / "home"))
    for name in ("FAKE_DBT_EXIT", "FAKE_DBT_SLEEP", "FAKE_DBT_IGNORE_INT"):
        monkeypatch.delenv(name, raising=False)
    # dbt settings of the machine running the tests (DBT_PROFILES_DIR...).
    for name in [name for name in os.environ if name.startswith("DBT_")]:
        monkeypatch.delenv(name)
    project = tmp_path / "project"
    project.mkdir()
    return SimpleFake(script, tmp_path / "record.json", project, tmp_path / "home")


class SimpleFake:
    def __init__(self, script, record, project, home):
        self.script, self.record_file, self.project, self.home = (
            script,
            record,
            project,
            home,
        )

    def record(self):
        return json.loads(self.record_file.read_text())


def test_local_orchestrator_registers_dbt_run():
    assert actions.resolve("dbt.run") is dbt_run.run


def test_it_runs_dbt_in_the_project_folder_with_the_run_vars(fake_dbt, caplog):
    caplog.set_level("INFO", logger=dbt_run.__name__)

    result = dbt_run.run(
        project_name="sakila",
        dir=str(fake_dbt.project),
        dbt_bin=str(fake_dbt.script),
        vars={"mine": "1", "logical_date": "overridden"},
        models="a",
        run_context=CONTEXT,
    )

    record = fake_dbt.record()
    work = (fake_dbt.home / "dbt" / "sakila").resolve()
    assert record["cwd"] == str(fake_dbt.project)
    assert record["argv"][:3] == ["run", "--vars", record["argv"][2]]
    assert record["argv"][3:] == ["--select", "a"]
    sent = json.loads(record["argv"][2])
    assert sent["mine"] == "1"
    assert sent["logical_date"] == "2022-01-01T00:00:00+00:00"
    assert sent["ds"] == "2022-01-01"
    assert sent["run_id"] == "r1"
    assert sent["dag_id"] == "sakila"
    assert record["env"] == {
        "DBT_LOG_PATH": str(work / "logs"),
        "DBT_TARGET_PATH": str(work / "target"),
        "DBT_PACKAGES_INSTALL_PATH": str(work / "dbt_packages"),
        "DBT_USE_COLORS": "false",
    }
    # The variables are the subprocess's only, not this process's.
    assert "DBT_LOG_PATH" not in os.environ
    assert result == {"run_results": str(work / "target" / "run_results.json")}
    assert "Running with dbt=fake" in caplog.text
    assert "Done." in caplog.text


def test_a_failing_dbt_fails_the_task(fake_dbt, monkeypatch):
    monkeypatch.setenv("FAKE_DBT_EXIT", "2")
    with pytest.raises(RuntimeError, match="exit code 2"):
        dbt_run.run(
            project_name="sakila",
            dir=str(fake_dbt.project),
            dbt_bin=str(fake_dbt.script),
        )


def test_a_missing_dbt_says_what_to_install(tmp_path):
    with pytest.raises(FileNotFoundError, match="debussy\\[dbt-duckdb\\]"):
        dbt_run.run(project_name="p", dir=str(tmp_path), dbt_bin=str(tmp_path / "no"))


def test_the_removed_flags_are_refused_before_dbt_runs(fake_dbt):
    with pytest.raises(ValueError, match="dbt 1.0 removed"):
        dbt_run.run(
            project_name="p",
            dir=str(fake_dbt.project),
            dbt_bin=str(fake_dbt.script),
            data=True,
        )
    assert not fake_dbt.record_file.exists()


def _gone(pid: int) -> bool:
    if WINDOWS:  # os.kill(pid, 0) is a Ctrl-C there
        listed = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}"],  # noqa: S607
            capture_output=True,
            check=True,
        )
        return str(pid).encode() not in listed.stdout
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


@pytest.mark.parametrize("ignores_sigint", [False, True])
def test_an_interrupted_run_stops_dbt(fake_dbt, monkeypatch, ignores_sigint):
    monkeypatch.setenv("FAKE_DBT_SLEEP", "1")
    if ignores_sigint:
        monkeypatch.setenv("FAKE_DBT_IGNORE_INT", "1")
    monkeypatch.setattr(dbt_run, "STOP_TIMEOUT", 1)
    original = dbt_run.log.info

    def ctrl_c(message, *args):
        # Ctrl-C while dbt runs: after its first line.
        if args and "Running with dbt" in str(args[0]):
            raise KeyboardInterrupt
        original(message, *args)

    monkeypatch.setattr(dbt_run.log, "info", ctrl_c)

    with pytest.raises(KeyboardInterrupt):
        dbt_run.run(
            project_name="p", dir=str(fake_dbt.project), dbt_bin=str(fake_dbt.script)
        )

    assert _gone(fake_dbt.record()["pid"])


def test_the_profiles_copy_is_removed_when_dbt_ends(fake_dbt, monkeypatch, tmp_path):
    monkeypatch.setenv("DEBUSSY__NOCLOUD__WAREHOUSE", str(tmp_path / "w.duckdb"))
    (fake_dbt.project / "profiles.yml").write_text(
        "wh:\n  outputs:\n    dev:\n      type: duckdb\n"
    )
    monkeypatch.setenv("FAKE_DBT_EXIT", "1")

    with pytest.raises(RuntimeError):
        dbt_run.run(
            project_name="sakila",
            dir=str(fake_dbt.project),
            profiles_dir=str(fake_dbt.project),
            dbt_bin=str(fake_dbt.script),
        )

    work = (fake_dbt.home / "dbt" / "sakila").resolve()
    argv = fake_dbt.record()["argv"]
    assert argv[argv.index("--profiles-dir") + 1] == str(work)
    assert not (work / "profiles.yml").exists()


def _real_dbt() -> str | None:
    """The dbt next to this Python, when dbt-duckdb is installed."""
    try:
        if importlib.util.find_spec("dbt.adapters.duckdb") is None:
            return None
    except ModuleNotFoundError:  # no dbt at all
        return None
    binary = Path(sys.executable).with_name("dbt.exe" if WINDOWS else "dbt")
    return str(binary) if binary.exists() else None


@pytest.mark.skipif(_real_dbt() is None, reason="needs dbt-duckdb")
def test_a_real_dbt_run_on_duckdb(tmp_path, monkeypatch):
    import duckdb

    warehouse = tmp_path / "warehouse.duckdb"
    monkeypatch.setenv("DEBUSSY__NOCLOUD__WAREHOUSE", str(warehouse))
    monkeypatch.setenv("DEBUSSY__LOCAL__HOME", str(tmp_path / "home"))
    monkeypatch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    with duckdb.connect(str(warehouse)) as connection:
        connection.execute("CREATE SCHEMA raw; CREATE TABLE raw.t AS SELECT 1 AS id")
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text(
        'name: p\nversion: "1.0.0"\nconfig-version: 2\nprofile: wh\n'
    )
    (project / "profiles.yml").write_text(
        "wh:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        "      schema: refined\n      threads: 1\n"
    )
    (project / "models" / "m.sql").write_text(
        textwrap.dedent("""\
            {{ config(materialized='table') }}
            select id, cast('{{ var("logical_date") }}' as timestamp) as d
            from raw.t
        """)
    )

    result = dbt_run.run(
        project_name="p",
        dir=str(project),
        profiles_dir=str(project),
        dbt_bin=_real_dbt(),
        run_context=CONTEXT,
    )

    assert Path(result["run_results"]).exists()
    with duckdb.connect(str(warehouse)) as connection:
        assert connection.execute("SELECT id, d FROM refined.m").fetchall() == [
            (1, datetime(2022, 1, 1))
        ]


class FakeProcess:
    """A process that ends by itself, or only when ``taskkill`` ends it."""

    pid = 42

    def __init__(self, ends):
        self.ends = ends

    def poll(self):
        return None

    def wait(self, timeout=None):
        if not self.ends:
            raise subprocess.TimeoutExpired("dbt", timeout)


@pytest.mark.parametrize("ends", [True, False])
def test_windows_waits_for_dbt_and_then_ends_it(monkeypatch, ends):
    process, commands = FakeProcess(ends), []

    def taskkill(command, **options):
        commands.append(command)
        process.ends = True

    monkeypatch.setattr(dbt_run, "WINDOWS", True)
    monkeypatch.setattr(dbt_run.subprocess, "run", taskkill)
    dbt_run.stop(process)
    assert commands == ([] if ends else [["taskkill", "/F", "/T", "/PID", "42"]])
