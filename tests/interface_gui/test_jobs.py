"""The operations of the desktop app, without Qt: here they run in this process."""

import datetime as dt
import json
import logging
import multiprocessing
import os
import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest

from debussy.application.new.dialog import UnsetConnection
from debussy.application.new.pipeline import NewPipeline
from debussy.application.runs import RunRequest
from debussy.core import local
from debussy.interface import gui
from debussy.interface.gui import jobs

DAY = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)


@pytest.fixture(autouse=True)
def restored(tmp_path, monkeypatch):
    """``work`` is for a process of its own: give this one back what it changes."""
    environment = dict(os.environ)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", list(sys.path))
    level = logging.getLogger().level
    for name in (local.LOCAL_HOME_VARIABLE, local.ENVIRONMENT_FILE_VARIABLE):
        os.environ.pop(name, None)
    yield
    os.environ.clear()
    os.environ.update(environment)
    logging.getLogger().setLevel(level)


def work(operation, folder=None, variables=None, answers=()):
    """Do ``operation``, and return the questions, what it told and its last message."""
    ours, theirs = multiprocessing.Pipe()
    for answer in answers:  # they wait in the pipe until they are asked
        ours.send(answer)
    told = {kind: [] for kind in (jobs.ASK, jobs.TOLD, jobs.LOG, jobs.TASK)}

    def read():
        while True:
            kind, value = ours.recv()
            if kind not in told:
                return kind, value
            told[kind].append(value)

    # A pipe holds only a few messages on Windows: read while the operation writes.
    with ThreadPoolExecutor(1) as reader:
        last = reader.submit(read)
        jobs.work(theirs, operation, folder, variables or {})
        kind, value = last.result()
    return told, kind, value


@pytest.fixture
def project(tmp_path):
    with sqlite3.connect(tmp_path / "shop.db") as connection:
        connection.execute("CREATE TABLE countries (code TEXT PRIMARY KEY)")
        connection.execute("INSERT INTO countries VALUES ('BR')")
    connection.close()
    folder = tmp_path / "shop"
    answers = {"platform": "none", "airflow": "no"}
    told, kind, files = work(
        jobs.CreateProject(folder, answers), answers=["dev", *[""] * 20]
    )
    assert kind == jobs.DONE
    assert folder / "environment.yaml" in files
    assert told[jobs.ASK][0].text.startswith("Name of the environment")
    return folder


@pytest.fixture
def variables(tmp_path):
    settings = {"type": "sqlite", "path": str(tmp_path / "shop.db")}
    return {"DEBUSSY__CONNECTION__SHOP_DB": json.dumps(settings)}


def test_create_read_and_run(project, variables):
    pytest.importorskip("duckdb")
    given = NewPipeline("sales", type="rdbms_ingestion", source="shop_db")
    told, kind, pipeline = work(
        jobs.CreatePipeline(given), project, variables, [["countries"]]
    )
    assert (kind, told[jobs.ASK]) == (
        jobs.DONE,
        [jobs.Question("Tables to ingest", choices=("countries",), several=True)],
    )
    _, kind, reading = work(jobs.ReadPipeline(pipeline), project, variables)
    (plan,) = reading.plans
    assert reading.model is None
    assert plan["problems"] == []
    assert plan["start_date"]

    request = RunRequest(
        str(pipeline),
        logical_date=DAY,
        data_interval_start=DAY,
        data_interval_end=DAY + dt.timedelta(days=1),
    )
    told, kind, outcomes = work(jobs.RunPipeline(request), project, variables)
    assert outcomes == {"sales": None}
    first, second, *_ = told[jobs.TASK]
    assert first[1:] == ("running", None, None)
    assert second[:2] == (first[0], "success")
    assert any("run finished" in line for line in told[jobs.LOG])

    # The source is not there anymore.
    variables["DEBUSSY__CONNECTION__SHOP_DB"] = '{"type": "sqlite", "path": "no.db"}'
    _, _, outcomes = work(jobs.RunPipeline(request), project, variables)
    assert "rdbms_to_raw_vault" in outcomes["sales"]


def test_an_error_has_the_names_of_the_form(project):
    given = NewPipeline("x", type="synthetic_to_rdbms", schedule="none")
    _, kind, failure = work(jobs.CreatePipeline(given), project)
    assert kind == jobs.FAILED
    assert failure.message.startswith("Synthetic data needs a Schedule")


def test_a_connection_that_is_not_set(project):
    given = NewPipeline("x", type="rdbms_ingestion", source="nope")
    _, _, failure = work(jobs.CreatePipeline(given), project)
    assert failure.unset.connection == "nope"


def test_an_error_of_the_user(project):
    _, _, failure = work(jobs.ReadPipeline(project / "nope.yaml"), project)
    assert failure == jobs.Failure(f"No such file: {project / 'nope.yaml'}")


class _Fails:
    def __init__(self, error):
        self.error = error

    def do(self, connection):
        raise self.error


def test_a_bug_is_in_the_log():
    told, kind, failure = work(_Fails(KeyError("a")))
    assert (kind, failure.message) == (jobs.FAILED, "KeyError: 'a'")
    assert "Traceback" in told[jobs.LOG][0]


def test_an_operation_that_is_cancelled():
    assert work(_Fails(KeyboardInterrupt()))[1] == jobs.CANCELLED


class _Asks:
    """Asks with each method of a ``Dialog``."""

    def do(self, connection):
        dialog = jobs.RemoteDialog(connection)
        dialog.connection_not_set(UnsetConnection("crm", "CRM", "{}"))
        dialog.warn("careful")
        return [
            dialog.answer("Another table (Enter: no more)", "x"),
            dialog.choose("Which", "a", ("a", "b")),
            dialog.require("Name", "movements"),
        ]


def test_the_questions_of_a_dialog():
    told, _, answers = work(_Asks(), answers=[" ", "b", " c "])
    assert answers == ["x", "b", "c"]
    assert told[jobs.ASK] == [
        jobs.Question("Another table", "x", when_empty="no more"),
        jobs.Question("Which", "a", ("a", "b"), only_choices=True),
        jobs.Question("Name", required=True),
    ]
    assert "crm is not set" in told[jobs.TOLD][0]
    assert told[jobs.TOLD][1] == "careful"


def test_the_command_says_which_extra_it_needs(monkeypatch, capsys):
    monkeypatch.setitem(sys.modules, "PySide6", None)
    monkeypatch.delitem(sys.modules, "PySide6.QtWidgets", raising=False)
    assert gui.main(["debussy-gui"]) == 2
    assert 'pip install "debussy[gui]"' in capsys.readouterr().err
