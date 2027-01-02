"""The window of the desktop app, on a screen that Qt keeps in memory."""

import datetime as dt
import os
import signal
import sqlite3
import time
from contextlib import closing

import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
pytest.importorskip("PySide6.QtWidgets", exc_type=ImportError)
pytest.importorskip("duckdb")

from PySide6.QtCore import QPoint, QPointF, Qt
from PySide6.QtGui import QWheelEvent
from PySide6.QtWidgets import (
    QApplication,
    QComboBox,
    QDialog,
    QFileDialog,
    QLineEdit,
    QListWidget,
    QMessageBox,
)

from debussy.core import local
from debussy.core.local import WINDOWS
from debussy.interface import gui
from debussy.interface.gui import app as gui_app
from debussy.interface.gui import dialogs, jobs, process, window
from debussy.interface.gui.connections import Connections
from debussy.interface.gui.forms import Field, Kind
from debussy.interface.gui.widgets import Choices, FieldWidget

DAY = dt.date(2026, 1, 1)
SECONDS = 90


@pytest.fixture(scope="module")
def app():
    return QApplication.instance() or QApplication([])


def wait(condition):
    """Let Qt work until ``condition()``."""
    end = time.monotonic() + SECONDS
    while not condition():
        QApplication.processEvents()
        time.sleep(0.01)
        assert time.monotonic() < end, "it took too long"


@pytest.fixture
def asked(monkeypatch):
    """The questions, which get what they propose."""
    found = []

    def answer(dialog):
        found.append(dialog.question)
        return QDialog.DialogCode.Accepted

    monkeypatch.setattr(dialogs.QuestionDialog, "exec", answer)
    return found


@pytest.fixture
def shown(app, tmp_path, monkeypatch, asked):
    """The window, on a new project with a source, and what it told the user."""
    for name in (local.LOCAL_HOME_VARIABLE, local.ENVIRONMENT_FILE_VARIABLE):
        monkeypatch.delenv(name, raising=False)
    with closing(sqlite3.connect(tmp_path / "shop.db")) as connection:
        connection.executescript(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT);"
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER,"
            " customer_id INTEGER REFERENCES customers (id));"
            "INSERT INTO customers VALUES (1, 'ana');"
            "INSERT INTO orders VALUES (1, 10, 1);"
        )
    told = []
    for name in ("information", "warning"):
        monkeypatch.setattr(QMessageBox, name, lambda _, *text: told.append(text))

    def create(dialog):
        dialog.name.setText("shop")
        dialog.folder.value = str(tmp_path)
        dialog.start_button.click()
        wait(lambda: dialog.result() or dialog.problem.text())
        return dialog.result()

    monkeypatch.setattr(dialogs.NewProjectDialog, "exec", create)
    found = window.Window()
    found.told = told
    found.new_project()
    assert found.project == (tmp_path / "shop").resolve()
    found.connections.set(
        "shop_db", {"type": "sqlite", "path": str(tmp_path / "shop.db")}
    )
    found.show()
    yield found
    if found.job is not None:
        found.cancel()
        wait(lambda: found.job is None)
    found.close()


def create(shown, monkeypatch, kind, name, values, movements=()):
    """Fill the form of ``kind``, as the user does, and open the new pipeline."""

    def fill(dialog):
        dialog.choose(kind)
        dialog.name.setText(name)
        dialog.start_date.setDate(dialogs._date_edit(DAY).date())
        fields, shared, table = dialog.part()
        fields.fill(values)
        shared.fill(values)
        for movement in movements:
            table.add_button.click()
            table.fields.fill(movement)
        dialog.start_button.click()
        wait(lambda: dialog.result() or dialog.problem.text())
        assert not dialog.problem.text()
        return dialog.result()

    monkeypatch.setattr(dialogs.NewPipelineDialog, "exec", fill)
    shown.new_pipeline()
    wait(lambda: shown.job is None)


def test_from_the_form_to_a_run(shown, monkeypatch, asked):
    create(shown, monkeypatch, "rdbms_ingestion", "sales", {"source": "shop_db"})
    assert asked[-1].choices == ("customers", "orders")
    assert shown.pipelines.currentItem().text() == "sales\nFrom a database"
    assert shown.files.count() == 3
    assert "composition_type: rdbms_ingestion" in shown.text.toPlainText()
    assert shown.canvas.scene().items()

    shown.validate()
    wait(lambda: shown.job is None)
    assert "Valid: its 16 tasks" in shown.statusBar().currentMessage()

    monkeypatch.setattr(dialogs.RunDialog, "exec", lambda dialog: True)
    shown.run()
    assert not shown.actions_by_name["Run"].isEnabled()
    wait(lambda: shown.job is None)
    assert shown.statusBar().currentMessage() == "The run succeeded"
    assert set(shown.states.values()) == {"success"}
    assert shown.tasks.item(0, 2).text() == "Done"
    assert "run finished" in shown.log.toPlainText()

    create(
        shown, monkeypatch, "dimensional_model", "star", {"from_pipeline": ("sales",)}
    )
    assert shown.told[-1][0] == "The pipeline was created"
    shown.run_day(DAY)
    wait(lambda: shown.job is None)
    assert shown.statusBar().currentMessage() == "The run succeeded"


def test_a_form_with_movements(shown, monkeypatch):
    create(
        shown,
        monkeypatch,
        "reverse_etl_warehouse_to_rdbms",
        "back",
        {"destination_type": "sqlite", "connection": "shop_db"},
        [
            {"name": "a", "query": "SELECT 1 AS id", "destination": "main.a"},
            {"name": "b", "table": "nope.b", "destination": "main.b"},
        ],
    )
    assert shown.tasks.rowCount() == 14
    shown.run_day(DAY)
    wait(lambda: shown.job is None)
    title, reason = shown.told[-1]
    assert title == "The run failed"
    assert "nope" in reason
    assert "failed" in shown.states.values()


def test_a_pipeline_that_cannot_be_read(shown):
    folder = shown.project / "pipelines/broken"
    folder.mkdir()
    (folder / "nightly.yaml").write_text("composition_type: rdbms_ingestion\n")
    shown.open_project(shown.project)
    wait(lambda: shown.job is None)
    assert shown.pipelines.currentItem().text().startswith("broken/nightly")
    assert shown.told[-1][0] == "It failed"
    assert not shown.actions_by_name["Run"].isEnabled()


def test_a_folder_that_is_not_a_project(shown, tmp_path, monkeypatch):
    monkeypatch.setattr(
        QFileDialog, "getExistingDirectory", lambda *_: str(tmp_path / "..")
    )
    shown.choose_project()
    assert shown.told[-1][0] == "Not a project"
    assert shown.project.name == "shop"


def test_a_validation_says_the_problems(shown):
    plan = {
        "dag_id": "x",
        "groups": {},
        "tasks": [],
        "problems": [{"message": "no driver"}],
    }
    shown._validated([plan])
    assert shown.told[-1] == ("The pipeline cannot run here", "no driver")


class Sleeps:
    """An operation that waits for the user to cancel it."""

    def do(self, connection):
        connection.send((jobs.LOG, "asleep"))
        time.sleep(SECONDS)


class Dies:
    def do(self, connection):
        os._exit(3)


def test_cancel(shown):
    shown._start(Sleeps(), lambda _: None, "Working...")
    wait(lambda: "asleep" in shown.log.toPlainText())
    shown.states = {"a": "running"}
    shown.cancel()
    shown.cancel()  # once is enough
    wait(lambda: shown.job is None)
    assert shown.statusBar().currentMessage() == "Cancelled"
    assert shown.states == {"a": "not_run"}


def test_a_process_that_dies(shown):
    shown._start(Dies(), lambda _: None, "Working...")
    wait(lambda: shown.job is None)
    assert "code 3" in shown.told[-1][1]


@pytest.mark.skipif(WINDOWS, reason="it has no signal to ask a process to stop")
def test_cancel_asks_before_it_stops(shown, monkeypatch):
    sent = []
    kill = os.kill

    def ignore_the_first(pid, number):
        sent.append(number)
        if number != signal.SIGINT:
            kill(pid, number)

    monkeypatch.setattr(os, "kill", ignore_the_first)
    monkeypatch.setattr(process, "_GRACE_MS", 1)
    shown._start(Sleeps(), lambda _: None, "Working...")
    wait(lambda: "asleep" in shown.log.toPlainText())
    shown.cancel()
    wait(lambda: shown.job is None)
    assert sent == [signal.SIGINT, signal.SIGTERM]
    assert shown.statusBar().currentMessage() == "Cancelled"


def test_on_windows_a_process_is_stopped_at_once(shown, monkeypatch):
    monkeypatch.setattr(process, "WINDOWS", True)
    shown._start(Sleeps(), lambda _: None, "Working...")
    wait(lambda: "asleep" in shown.log.toPlainText())
    shown.cancel()
    wait(lambda: shown.job is None)
    assert shown.statusBar().currentMessage() == "Cancelled"


def test_closing_the_window_stops_the_run(shown):
    shown._start(Sleeps(), lambda _: None, "Working...")
    wait(lambda: "asleep" in shown.log.toPlainText())
    shown.close()
    wait(lambda: shown.job is None)


def test_nothing_is_open(app):
    empty = window.Window()
    enabled = {name for name, act in empty.actions_by_name.items() if act.isEnabled()}
    assert enabled == {"New project", "Open project", "Connections"}
    empty.validate()
    empty._list_tasks()
    assert empty.job is None
    with pytest.raises(ValueError, match="No project is open"):
        empty.new_pipeline()


# -- the windows that ask -------------------------------------------------
@pytest.mark.parametrize(
    ("question", "editor", "answer"),
    [
        (jobs.Question("Key", "id", when_empty="none"), QLineEdit, "id"),
        (jobs.Question("Which", "b", ("a", "b"), only_choices=True), QComboBox, "b"),
        (
            jobs.Question("Tables", choices=("a", "b"), several=True),
            QListWidget,
            ["a", "b"],
        ),
    ],
)
def test_a_question_proposes_its_default(app, question, editor, answer):
    dialog = dialogs.QuestionDialog(question)
    assert isinstance(dialog.editor, editor)
    assert dialog.answer() == answer


def test_a_question_that_needs_an_answer(app):
    dialog = dialogs.QuestionDialog(jobs.Question("Name", required=True))
    assert not dialog.ok.isEnabled()
    dialog.editor.setText("x")
    assert dialog.ok.isEnabled()


class AsksTwice:
    def do(self, connection):
        dialog = jobs.RemoteDialog(connection)
        return [dialog.answer("One", "1"), dialog.several("Two", ["a", "b"])]


@pytest.mark.parametrize("accepts", [True, False])
def test_accept_the_rest_or_cancel(app, monkeypatch, accepts):
    asked = []

    def answer(dialog):
        asked.append(dialog.question.text)
        if accepts:
            dialog._accept_rest()
        return dialog.result()

    monkeypatch.setattr(dialogs.QuestionDialog, "exec", answer)
    job = process.Job(AsksTwice(), None, {})
    ended = []
    job.done.connect(ended.append)
    job.cancelled.connect(lambda: ended.append("cancelled"))
    answers = dialogs.Answers(job, None)
    job.start()
    wait(lambda: ended)
    assert asked == ["One"]
    assert ended == [["1", ["a", "b"]] if accepts else "cancelled"]
    assert answers


def test_the_window_of_a_connection(app):
    connections = Connections()
    dialog = dialogs.ConnectionDialog(connections, "crm")
    dialog.type.setCurrentText("mysql")
    dialog.settings["port"].setText("x")
    dialog._set()
    assert dialog.problem.text() == "The port is a number"
    dialog.settings["port"].setText("3306")
    dialog.others.setPlainText('{"ssl": true}')
    dialog._set()
    assert dialog.result()
    assert connections.settings("crm") == {"type": "mysql", "port": 3306, "ssl": True}
    # It shows again what was set.
    again = dialogs.ConnectionDialog(connections, "crm")
    assert again.type.currentText() == "mysql"
    assert again.settings["port"].text() == "3306"
    assert again.others.toPlainText() == '{"ssl": true}'


def test_the_form_asks_for_the_connection_that_is_not_set(shown, monkeypatch, tmp_path):
    asked = []

    def set_it(dialog):
        asked.append(dialog.name.currentText())
        dialog.type.setCurrentText("sqlite")
        dialog.settings["path"].setText(str(tmp_path / "shop.db"))
        dialog._set()
        return dialog.result()

    monkeypatch.setattr(dialogs.ConnectionDialog, "exec", set_it)
    create(shown, monkeypatch, "rdbms_ingestion", "sales", {"source": "other"})
    assert asked == ["other"]
    shown.set_connection()
    assert len(asked) == 2


def test_a_form_that_is_not_complete(shown):
    dialog = dialogs.NewPipelineDialog(shown.project, Choices(), shown.connections)
    dialog.start_button.click()
    assert dialog.problem.text() == "Fill in the name of the pipeline"
    dialog.choose("dbt_transformation")
    assert dialog.problem.text() == ""
    dialog.reject()
    assert not dialog.result()
    project = dialogs.NewProjectDialog()
    project.start_button.click()
    assert project.problem.text() == "Fill in the name of the project"


def test_closing_a_form_cancels_its_job(shown):
    dialog = dialogs.NewPipelineDialog(shown.project, Choices(), shown.connections)
    dialog.make_job = lambda: process.Job(Sleeps(), None, {}, dialog)
    dialog.start_button.click()
    dialog.reject()
    wait(lambda: dialog.start_button.isEnabled())
    assert dialog.status.text() == ""


def test_a_process_that_leaves_the_pipe_open(app):
    """As on Windows, when it is stopped before it takes its end of the pipe."""
    job = process.Job(Dies(), None, {})
    kept = os.dup(job._theirs.fileno()) if not WINDOWS else None
    ended = []
    job.failed.connect(ended.append)
    job.start()
    wait(lambda: ended)
    assert "code 3" in ended[0].message
    if kept is not None:
        os.close(kept)


def test_remove_a_movement(shown):
    dialog = dialogs.NewPipelineDialog(shown.project, Choices(), shown.connections)
    dialog.choose("sql_transformation")
    movements = dialog.part()[2]
    for name in ("a", "b"):
        movements.add()
        movements.fields.fill({"name": name, "query": f"SELECT '{name}'"})
    movements.names.setCurrentRow(0)
    assert movements.fields.values()["query"] == "SELECT 'a'"
    movements.remove()
    assert [movement["name"] for movement in movements.values()] == ["b"]
    movements.remove()
    movements.remove()
    assert movements.values() == []
    assert not movements.fields.isEnabled()


def test_the_buttons_of_a_field(app, monkeypatch):
    names = ["crm"]
    choices = Choices(connections=lambda: names, set_connection=names.append)
    widget = FieldWidget(Field("source", "Source", Kind.CONNECTION), choices)
    widget.value = "shop"
    widget._set_connection()
    assert widget.value == "shop"
    assert widget.editor.count() == 2
    monkeypatch.setattr(QFileDialog, "getExistingDirectory", lambda *_: "/data/dbt")
    folder = FieldWidget(Field("dbt_project", "Project", Kind.FOLDER), choices)
    folder._browse()
    assert folder.value.replace("\\", "/") == "/data/dbt"


def test_the_list_of_pipelines_to_choose(app):
    choices = Choices({"sales": "rdbms_ingestion", "star": "dimensional_model"})
    kinds = ("rdbms_ingestion",)
    widget = FieldWidget(Field("x", "X", Kind.PIPELINES, choices=kinds), choices)
    assert widget.editor.count() == 1
    widget.value = ("sales",)
    assert widget.value == ("sales",)
    widget.value = ()
    assert widget.value == ()


def test_the_wheel_zooms_the_drawing(shown):
    canvas = shown.canvas
    canvas.show_text("nothing")
    before = canvas.transform().m11()
    for turn in (120, 120, -120):
        event = QWheelEvent(
            QPointF(5, 5),
            QPointF(5, 5),
            QPoint(),
            QPoint(0, turn),
            Qt.MouseButton.NoButton,
            Qt.KeyboardModifier.NoModifier,
            Qt.ScrollPhase.NoScrollPhase,
            False,
        )
        canvas.wheelEvent(event)
    assert canvas.transform().m11() > before
    canvas.resize(300, 200)
    assert canvas.transform().m11() > before


def test_the_command_opens_a_project(shown, monkeypatch):
    opened = []
    monkeypatch.setattr(gui_app, "QApplication", FakeApplication)
    monkeypatch.setattr(
        window.Window, "open_project", lambda _, path: opened.append(path)
    )
    assert gui.main(["debussy-gui", str(shown.project)]) == 0
    assert opened == [shown.project]


class FakeApplication:
    """In place of the one that the tests have: there is one in a process."""

    def __init__(self, arguments):
        self.arguments = arguments

    def setApplicationName(self, name):
        pass

    def setStyle(self, name):
        pass

    def exec(self):
        return 0
