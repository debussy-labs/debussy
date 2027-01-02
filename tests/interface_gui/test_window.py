"""The window of the desktop app, on a screen that Qt keeps in memory."""

import datetime as dt
import os
import signal
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
pytest.importorskip("PySide6.QtWidgets", exc_type=ImportError)
pytest.importorskip("duckdb")

from PySide6.QtCore import QEvent, QPoint, QPointF, QProcess, QSettings, Qt, QTime
from PySide6.QtGui import (
    QDesktopServices,
    QKeyEvent,
    QNativeGestureEvent,
    QPalette,
    QPointingDevice,
    QTextCursor,
    QWheelEvent,
)
from PySide6.QtWidgets import (
    QApplication,
    QCheckBox,
    QComboBox,
    QDialog,
    QFileDialog,
    QLineEdit,
    QListWidget,
    QMessageBox,
    QToolButton,
)

from debussy.application.browser import Database, TextRows
from debussy.core import local
from debussy.core.local import WINDOWS
from debussy.interface import gui
from debussy.interface.gui import app as gui_app
from debussy.interface.gui import dialogs, jobs, process, project, theme, window
from debussy.interface.gui import settings as app_settings
from debussy.interface.gui.connections import Connections
from debussy.interface.gui.drawing import flow
from debussy.interface.gui.drawing.steps import Steps
from debussy.interface.gui.forms import Field, Kind
from debussy.interface.gui.pages.browser import RowsTable
from debussy.interface.gui.pages.environment import EnvironmentPage
from debussy.interface.gui.pages.files import editors, opening
from debussy.interface.gui.pages.files import texts as file_texts
from debussy.interface.gui.pages.files.page import FilePage
from debussy.interface.gui.pages.files.panel import TextPanel
from debussy.interface.gui.pages.files.texts import Texts
from debussy.interface.gui.pages.home import SAMPLE
from debussy.interface.gui.schedule.cron import Every
from debussy.interface.gui.schedule.editor import ScheduleEditor
from debussy.interface.gui.sidebar import Kind as PlaceKind
from debussy.interface.gui.sidebar import Place
from debussy.interface.gui.theme import Theme
from debussy.interface.gui.widgets import Choices, FieldWidget, Problem
from debussy.provider.cloud import nocloud

DAY = dt.date(2026, 1, 1)
SECONDS = 90
CONTROL = Qt.KeyboardModifier.ControlModifier


@pytest.fixture(scope="module")
def app():
    return QApplication.instance() or QApplication([])


@pytest.fixture(autouse=True)
def settings(tmp_path, monkeypatch):
    """The settings of the app, in a file of the test."""
    path = str(tmp_path / "settings.ini")
    for module in (theme, opening):
        monkeypatch.setattr(
            module, "settings", lambda: QSettings(path, QSettings.Format.IniFormat)
        )
    yield
    theme.apply(Theme.SYSTEM)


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
    assert shown.sidebar.currentItem().text(0) == "sales\nFrom a database"
    assert shown.pages.currentWidget() is shown.work
    assert shown.work.canvas.scene().items()

    shown.validate()
    wait(lambda: shown.job is None)
    assert "Valid: its 16 tasks" in shown.statusBar().currentMessage()

    offers = []

    def accept(dialog):
        offers.append(bool(dialog.findChildren(QCheckBox)))
        return True

    monkeypatch.setattr(dialogs.RunDialog, "exec", accept)
    shown.run()
    assert offers == [False]  # this environment has no cloud to leave out
    assert not shown.actions_by_name["Run"].isEnabled()
    wait(lambda: shown.job is None)
    assert shown.statusBar().currentMessage() == "The run succeeded"
    assert set(shown.work.states.values()) == {"success"}
    runs = shown.work.runs
    (row,) = runs.runs
    assert runs.names.item(0).text().split("\n")[1].startswith("Worked · ")
    tables = runs.summary.tables
    assert [tables.topLevelItem(n).text(4) for n in (0, 1)] == ["Done", "Done"]
    assert "run finished" in runs.log.text.toPlainText()
    shown.show_home()
    assert [mark.text() for mark in shown.home.marks] == ["✓"] * 4
    assert shown.home.notes[3].text() == "It worked: sales"

    create(
        shown, monkeypatch, "dimensional_model", "star", {"from_pipeline": ("sales",)}
    )
    assert shown.told[-1][0] == "The pipeline was created"
    shown.run_day(DAY)
    wait(lambda: shown.job is None)
    assert shown.statusBar().currentMessage() == "The run succeeded"


def test_a_run_may_leave_the_cloud_out(app):
    dialog = dialogs.RunDialog(DAY, in_cloud=True)
    assert dialog.findChildren(QCheckBox)[0].isEnabled()


def texts(shown):
    """The items of the side bar that open something."""
    return [item.text(0) for item in shown.sidebar.places().values()]


def test_the_side_bar_shows_the_files_of_the_project(shown, monkeypatch):
    assert texts(shown) == ["Environment\nenvironment.yaml", "README.md"]
    # A new project has no pipeline: the first page says what comes next.
    assert shown.pages.currentWidget() is shown.home
    assert [mark.text() for mark in shown.home.marks] == ["✓", "2", "3", "4"]

    create(shown, monkeypatch, "rdbms_ingestion", "sales", {"source": "shop_db"})
    assert set(texts(shown)) == {
        *("Environment\nenvironment.yaml", "README.md", "sales\nFrom a database"),
        *("composition.yaml", "table_schemas/customers.yaml"),
        "table_schemas/orders.yaml",
    }
    shown.show_home()
    assert [mark.text() for mark in shown.home.marks] == ["✓", "✓", "✓", "4"]
    assert shown.sidebar.place() is None

    composition = shown.project / "pipelines/sales/composition.yaml"
    shown.sidebar.choose(Place(PlaceKind.FILE, composition, composition))
    assert shown.pages.currentWidget() is shown.file
    assert "composition_type: rdbms_ingestion" in shown.file.text.editor.toPlainText()
    assert shown.work.name.text() == "sales"
    assert shown.work.about.text() == (
        "From a database · pipelines/sales/composition.yaml"
    )

    # The pipeline that is open is not read again, and keeps what its run left.
    shown.work.states = {"a": "success"}
    shown.sidebar.choose(Place(PlaceKind.PIPELINE, composition, composition))
    shown.sidebar.choose(Place(PlaceKind.PIPELINE, composition, composition))
    assert shown.job is None
    assert shown.work.states == {"a": "success"}


def test_the_actions_on_a_pipeline_are_in_its_page(shown):
    assert [action.text() for action in shown.bar.actions() if action.text()] == [
        *("Home", "New project", "Open project", "New pipeline", "Connections"),
        "Data",
    ]
    buttons = {button.text() for button in shown.work.findChildren(QToolButton)}
    assert {"Validate", "Run", "Cancel"} <= buttons


def test_open_a_file_in_the_editor_that_the_user_chooses(app, tmp_path, monkeypatch):
    files, programs, told = [], [], []
    monkeypatch.setattr(QDesktopServices, "openUrl", lambda url: files.append(url) or 1)
    monkeypatch.setattr(
        QProcess,
        "startDetached",
        lambda program, arguments: (programs.append((program, arguments)) or True, 1),
    )
    monkeypatch.setattr(QMessageBox, "warning", lambda _, *text: told.append(text))
    code, other = tmp_path / "code", tmp_path / "other"
    for program in (code, other):
        program.touch()
    known = [editors.Editor("Visual Studio Code", code)]
    for module in (opening, editors):
        monkeypatch.setattr(module, "installed_editors", lambda: list(known))
    page = FilePage(TextPanel(Texts()))
    file = tmp_path / "a.yaml"
    file.write_text("a: 1")
    page.show_file(file, "a.yaml")
    button = page.findChild(opening.OpenButton)
    page.show()

    def choices():
        button.choices.aboutToShow.emit()
        return {act.text(): act for act in button.choices.actions() if act.text()}

    # The first click shows the menu.
    assert button.popupMode() is QToolButton.ToolButtonPopupMode.InstantPopup
    system = "The app of the system for the file"
    assert list(choices()) == ["Visual Studio Code", system, "Another app..."]
    choices()["Visual Studio Code"].trigger()
    assert programs == [(str(code), [str(file)])]
    # The next one opens the file, and the arrow has the others.
    assert button.popupMode() is QToolButton.ToolButtonPopupMode.MenuButtonPopup
    assert button.text() == "Open in Visual Studio Code"
    assert choices()["Visual Studio Code"].isChecked()
    button.click()
    assert len(programs) == 2

    monkeypatch.setattr(QFileDialog, "getOpenFileName", lambda *_: ("", ""))
    choices()["Another app..."].trigger()
    assert len(programs) == 2
    monkeypatch.setattr(QFileDialog, "getOpenFileName", lambda *_: (str(other), ""))
    choices()["Another app..."].trigger()
    assert programs[-1] == (str(other), [str(file)])
    assert choices()["other"].isChecked()

    choices()[system].trigger()
    assert Path(files[0].toLocalFile()) == file
    assert button.text() == "Open in an editor"

    monkeypatch.setattr(QProcess, "startDetached", lambda *_: (False, 0))
    choices()["Visual Studio Code"].trigger()
    assert "Visual Studio Code did not open" in told[0][1]
    # An editor that is not there any more is not a choice.
    code.unlink()
    page.hide()
    page.show()
    assert button.popupMode() is QToolButton.ToolButtonPopupMode.InstantPopup


def test_a_long_file_shows_its_start(app, tmp_path):
    (tmp_path / "data.csv").write_text("x" * (file_texts._MOST_TEXT + 1))
    page = FilePage(TextPanel(Texts()))
    page.show_file(tmp_path / "data.csv", "data.csv")
    assert page.text.editor.toPlainText().endswith(
        "The file goes on: open it in an editor."
    )
    (tmp_path / "shop.db").write_bytes(b"SQLite\0")
    page.show_file(tmp_path / "shop.db", "shop.db")
    assert page.text.editor.toPlainText() == "This file is not a text."


def test_the_buttons_of_the_first_page(shown, monkeypatch):
    asked = []
    monkeypatch.setattr(
        dialogs.ConnectionDialog, "exec", lambda dialog: asked.append("connection")
    )
    shown.home.buttons["Connections"].click()
    assert asked == ["connection"]
    assert shown.home.marks[1].text() == "✓"


def test_a_folder_with_too_many_files(tmp_path, monkeypatch):
    monkeypatch.setattr(project, "_MOST_FILES", 2)
    for name in ("a", "b", "c", ".hidden"):
        (tmp_path / name).touch()
    (tmp_path / "venv").mkdir()
    (tmp_path / "venv/pyvenv.cfg").touch()
    assert [path.name for path in project.other_files(tmp_path)] == ["a", "b"]


def test_change_the_environment(shown):
    path = shown.project / "environment.yaml"
    path.write_text("# mine\n" + path.read_text(encoding="utf-8"), encoding="utf-8")
    before = path.read_text(encoding="utf-8")
    place = Place(PlaceKind.ENVIRONMENT, path)
    shown.sidebar.choose(place)
    page = shown.environment
    assert shown.pages.currentWidget() is page
    assert not page.save_button.isEnabled()
    assert not page.editors["warehouse", "type"].isEnabled()
    dataset = page.editors["layers", "raw", "raw_dataset"]

    page.editors["name",].setText("no name: x{")
    page.save()
    assert "name" in page.problem.text()
    assert path.read_text(encoding="utf-8") == before
    page.undo_button.click()
    assert page.editors["name",].text() == "dev"

    dataset = page.editors["layers", "raw", "raw_dataset"]
    dataset.setText("raw_data")
    shown.show_home()
    shown.sidebar.choose(place)  # it keeps what was not saved
    page.save_button.click()
    assert path.read_text(encoding="utf-8") == before.replace("debussy_raw", "raw_data")
    assert shown.statusBar().currentMessage() == "The environment was saved"
    page.tabs.setCurrentWidget(page.text)
    assert page.text.editor.toPlainText() == path.read_text(encoding="utf-8")


def test_an_environment_that_is_broken(app, tmp_path):
    page = EnvironmentPage(TextPanel(Texts()))
    (tmp_path / "environment.yaml").write_text("a: [")
    page.show_environment(tmp_path / "environment.yaml")
    assert "not valid YAML" in page.problem.text()
    assert page.editors == {}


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
    shown.run_day(DAY)
    wait(lambda: shown.job is None)
    title, reason = shown.told[-1]
    assert title == "The run failed"
    assert "nope" in reason
    assert "failed" in shown.work.states.values()

    runs = shown.work.runs
    assert runs.problem.text().startswith("b: Query the warehouse. ")
    assert runs.resume_button.text() == "Continue from the step that failed"
    runs.log.go_to_error()
    assert "task failed" in runs.log.text.textCursor().selectedText()
    # In the same run, and over the same data.
    runs.resume_button.click()
    wait(lambda: shown.job is None)
    (run,) = runs.runs
    assert run.log().count("run started") == 2
    runs.again_button.click()
    assert not runs.again_button.isEnabled()
    wait(lambda: len(runs.runs) == 2)
    assert runs.names.item(0).text().split("\n")[1] == "Running"
    assert runs.names.currentRow() == 0
    assert not runs.resume_button.isVisibleTo(runs)
    wait(lambda: shown.job is None)
    assert runs.runs[0].result.context.logical_date.date() == DAY


def test_a_pipeline_that_cannot_be_read(shown):
    folder = shown.project / "pipelines/broken"
    folder.mkdir()
    (folder / "nightly.yaml").write_text("composition_type: rdbms_ingestion\n")
    shown.open_project(shown.project)
    wait(lambda: shown.job is None)
    assert shown.sidebar.currentItem().text(0).startswith("broken/nightly")
    assert shown.told[-1][0] == "It failed"
    assert not shown.actions_by_name["Run"].isEnabled()
    tabs = shown.work.tabs
    assert tabs.isTabVisible(tabs.indexOf(shown.work.problem))
    assert shown.work.problem.toPlainText()


def test_a_run_that_does_not_say_where_it_ran(shown, monkeypatch):
    create(shown, monkeypatch, "rdbms_ingestion", "sales", {"source": "shop_db"})
    shown.run_day(DAY)
    wait(lambda: shown.job is None)
    (run,) = shown.work.runs.runs
    assert run.result.local is False
    run.result.local = None
    monkeypatch.setattr(window, "uses_cloud", lambda _: True)
    shown.run_again(run)
    assert shown.told[-1][0] == "Where did it run?"
    assert shown.job is None
    monkeypatch.setattr(shown, "_has_unsaved", lambda: True)
    shown.resume(run)
    assert shown.job is None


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
    shown._validated(jobs.Reading([plan]))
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
    wait(lambda: "asleep" in shown.work.problem.toPlainText())
    shown.work.states = {"a": "running"}
    shown.cancel()
    shown.cancel()  # once is enough
    wait(lambda: shown.job is None)
    assert shown.statusBar().currentMessage() == "Cancelled"
    assert shown.work.states == {"a": "not_run"}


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
    wait(lambda: "asleep" in shown.work.problem.toPlainText())
    shown.cancel()
    wait(lambda: shown.job is None)
    assert sent == [signal.SIGINT, signal.SIGTERM]
    assert shown.statusBar().currentMessage() == "Cancelled"


def test_on_windows_a_process_is_stopped_at_once(shown, monkeypatch):
    monkeypatch.setattr(process, "WINDOWS", True)
    shown._start(Sleeps(), lambda _: None, "Working...")
    wait(lambda: "asleep" in shown.work.problem.toPlainText())
    shown.cancel()
    wait(lambda: shown.job is None)
    assert shown.statusBar().currentMessage() == "Cancelled"


def test_closing_the_window_stops_the_run(shown):
    shown._start(Sleeps(), lambda _: None, "Working...")
    wait(lambda: "asleep" in shown.work.problem.toPlainText())
    shown.close()
    wait(lambda: shown.job is None)


def test_nothing_is_open(app):
    empty = window.Window()
    enabled = {name for name, act in empty.actions_by_name.items() if act.isEnabled()}
    assert enabled == {"Home", "New project", "Open project", "Connections"}
    empty.validate()
    empty.work.start_again()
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


def test_a_new_connection_is_a_sqlite_file(app, monkeypatch):
    dialog = dialogs.ConnectionDialog(Connections())
    assert dialog.type.currentText() == "sqlite"

    def shows(name):
        return dialog._form.isRowVisible(dialog.settings[name])

    assert (shows("path"), shows("host")) == (True, False)
    monkeypatch.setattr(QFileDialog, "getOpenFileName", lambda *_: ("My shop.db", ""))
    dialog.file_buttons["Browse..."].click()
    assert dialog.settings["path"].text() == "My shop.db"
    assert dialog.name.currentText() == "my_shop"

    # Each type proposes its port, until the user writes another.
    for kind, port in (("mysql", "3306"), ("postgresql", "5432"), ("mssql", "1433")):
        dialog.type.setCurrentText(kind)
        assert dialog.settings["port"].text() == port
    dialog.settings["port"].setText("5433")
    dialog.type.setCurrentText("mysql")
    assert dialog.settings["port"].text() == "5433"
    assert (shows("path"), shows("host")) == (False, True)
    # A name does not clear what is filled, and the path is not of this type.
    dialog.name.setCurrentText("crm")
    dialog._set()
    assert dialog._connections.settings("crm") == {"type": "mysql", "port": 5433}


def test_the_settings_are_of_the_app():
    assert app_settings.settings().applicationName() == "debussy-gui"


def test_choose_a_theme(app):
    shown = window.Window()
    shown.show()
    system, light, dark = shown.themes.actions()
    assert system.isChecked()
    shown.work.canvas.show_text("Nothing yet")
    before = app.palette()

    dark.trigger()
    QApplication.processEvents()
    assert theme.is_dark(shown.palette())
    assert shown.work.canvas.backgroundBrush().color().lightness() < 50
    problem = Problem()
    problem.say("Wrong")
    assert "#ff9a92" in problem.styleSheet()
    # A drawing changes with the theme too.
    task = {"id": "a", "group": None, "upstream": []}
    shown._read(jobs.Reading([{"dag_id": "x", "groups": {}, "tasks": [task]}]))
    light.trigger()
    QApplication.processEvents()
    assert not theme.is_dark(shown.palette())
    assert shown.work.canvas.backgroundBrush().color().lightness() > 200

    # The next time, the app opens with it.
    assert theme.saved() is Theme.LIGHT
    assert window.Window().themes.checkedAction().text() == "Light"
    system.trigger()
    QApplication.processEvents()
    assert app.palette() == before
    shown.close()


def test_create_the_file_of_a_connection(app, monkeypatch, tmp_path):
    dialog = dialogs.ConnectionDialog(Connections())
    chosen = []
    monkeypatch.setattr(
        QFileDialog, "getSaveFileName", lambda *_, **__: (str(chosen[-1]), "")
    )
    empty, sample = dialog.file_buttons["New, empty..."], tmp_path / "sample.db"
    chosen.append("")
    empty.click()
    assert dialog.settings["path"].text() == ""
    chosen.append(tmp_path / "empty.db")
    empty.click()
    assert chosen[-1].read_bytes() == b""
    assert dialog.name.currentText() == "empty"

    # What exists is not touched.
    for button in dialog.file_buttons.values():
        if button.text() != "Browse...":
            button.click()
            assert "give another name" in dialog.problem.text()
    chosen.append(sample)
    dialog.file_buttons["New, with sample data..."].click()
    assert dialog.problem.text() == ""
    assert dialog.settings["path"].text() == str(sample)
    with closing(sqlite3.connect(sample)) as connection:
        assert connection.execute("SELECT count(*) FROM customers").fetchone() == (8,)


def test_try_debussy_with_the_sample_database(shown, monkeypatch):
    shown.home.buttons[SAMPLE].click()
    shown.home.buttons[SAMPLE].click()  # it is there already
    assert shown.told[-1][0] == "The sample database is ready"
    assert shown.home.marks[1].text() == "✓"
    assert "README.md" in texts(shown)
    assert not any("sample" in text for text in texts(shown))

    create(shown, monkeypatch, "rdbms_ingestion", "shop", {"source": "sample"})
    create(
        shown, monkeypatch, "dimensional_model", "star", {"from_pipeline": ("shop",)}
    )
    today = dt.datetime.now(dt.UTC).date()
    for name in ("shop", "star"):
        path = shown.project / f"pipelines/{name}/composition.yaml"
        shown.sidebar.choose(Place(PlaceKind.PIPELINE, path, path))
        wait(lambda: shown.job is None)
        shown.run_day(today)
        wait(lambda: shown.job is None)
        assert shown.statusBar().currentMessage() == "The run succeeded"
        has_model = shown.work.tabs.isTabVisible(1)
        assert has_model is (name == "star")
    drawn = shown.work.model.panel.tables.items_by_name
    assert {name.partition("_")[0] for name in drawn} == {"dim", "fact"}


def test_change_a_model(shown, monkeypatch):
    create(shown, monkeypatch, "rdbms_ingestion", "shop", {"source": "shop_db"})
    create(shown, monkeypatch, "data_vault", "vault", {"from_pipeline": ("shop",)})
    page = shown.work.model
    page.panel.tables.choose("sat_customer")
    page.form.name.setText("person")
    page.form.apply_button.click()
    for action in (shown.validate, shown.run):
        action()
        assert shown.told.pop()[0] == "The model is not saved"
        assert shown.job is None

    answers = [QMessageBox.StandardButton.No, QMessageBox.StandardButton.Yes]
    asked = []
    monkeypatch.setattr(
        QMessageBox, "question", lambda _, *text: asked.append(text) or answers.pop(0)
    )
    assert not shown.close()
    assert "vault/composition.yaml has changes" in asked[0][1]
    page.save_button.click()
    wait(lambda: shown.job is None)
    assert "sat_person" in page.panel.tables.items_by_name
    assert page.undo_button.isEnabled()
    shown.validate()
    wait(lambda: shown.job is None)
    assert "person" in page.draft.path.read_text(encoding="utf-8")
    page.undo()
    assert shown.close()  # the answer is yes
    page.redo()


def test_the_diagram_of_a_source(shown):
    page = shown.data
    shown.explore()
    wait(lambda: shown.job is None)
    page.tabs.setCurrentWidget(page.diagram)
    wait(lambda: shown.job is None)
    assert page.diagram.tables._message == "There is no table to draw"
    page.databases.setCurrentText("shop_db")
    page.databases.activated.emit(1)  # it lists the tables, and then draws them
    wait(lambda: shown.job is None and page.diagram.tables.items_by_name)
    assert set(page.diagram.tables.items_by_name) == {"customers", "orders"}
    assert page.diagram.note.text() == ""

    page.filter.setText("orders")
    page.draw_button.click()
    wait(lambda: shown.job is None)
    assert set(page.diagram.tables.items_by_name) == {"orders"}
    assert "no foreign key" in page.diagram.note.text()
    page.filter.setText("nope")
    page.draw_button.click()
    wait(lambda: shown.job is None)
    assert page.diagram.tables._message == "There is no table to draw"
    page.show_problem("It was cancelled")
    assert page.diagram.tables._message == "It was cancelled"


def test_the_diagram_of_the_warehouse(shown, tmp_path, monkeypatch):
    """With no connection to choose: its file is the one of the project."""
    duckdb = pytest.importorskip("duckdb")
    file = tmp_path / "dw.duckdb"
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, str(file))
    with closing(duckdb.connect(str(file))) as db:
        db.execute("CREATE SCHEMA debussy_raw")
        db.execute("CREATE TABLE debussy_raw.shop_orders (id BIGINT)")
        db.execute("CREATE SCHEMA debussy_trusted")
        db.execute("CREATE TABLE debussy_trusted.hub_order (id BIGINT)")
    page = shown.data
    shown.explore()
    wait(lambda: shown.job is None)
    page.tabs.setCurrentWidget(page.diagram)
    wait(lambda: shown.job is None and page.diagram.tables.items_by_name)
    drawing = page.diagram.tables
    assert set(drawing.items_by_name) == {"shop_orders", "hub_order"}
    assert "the lines are the ones of the data vaults" in page.diagram.note.text()
    groups = ["Raw · debussy_raw", "Clean · debussy_trusted"]
    assert [area.title for area in drawing.areas] == groups
    before = drawing.areas[0].boundingRect()
    drawing.items_by_name["shop_orders"].moveBy(0, 300)
    assert drawing.areas[0].boundingRect().bottom() > before.bottom()
    drawing.grab()

    raw, clean = page.tables.groups.values()
    assert [raw.text(0), clean.text(0)] == groups
    page.tables.itemClicked.emit(raw, 0)  # a group has no rows
    page.tables.itemDoubleClicked.emit(raw, 0)
    assert page.sql.toPlainText() == ""
    page.tables.itemClicked.emit(raw.child(0), 0)
    assert page.sql.toPlainText().endswith("FROM debussy_raw.shop_orders")
    page.filter.setText("hub")
    assert raw.isHidden()
    assert not clean.isHidden()
    page.filter.clear()

    assert list(page.layers) == ["Raw", "Clean"]
    page.layers["Raw"].click()
    wait(lambda: shown.job is None)
    assert set(drawing.items_by_name) == {"hub_order"}
    page.refresh()
    wait(lambda: shown.job is None)
    assert not page.layers["Raw"].isChecked()


def test_the_sample_database_comes_with_its_project(shown, tmp_path):
    shown.use_sample()
    project, other = shown.project, tmp_path / "other"
    other.mkdir()
    (other / "environment.yaml").touch()
    again = window.Window()  # as when the app opens again
    again.open_project(project)
    assert again.connections.settings("sample")["path"] == str(
        project / window._SAMPLE_FILE
    )
    assert again.home.marks[1].text() == "✓"
    again.open_project(other)
    assert "sample" not in again.connections.names()

    mine = {"type": "sqlite", "path": "mine.db"}
    again.connections.set("sample", mine)
    again.open_project(project)
    assert again.connections.settings("sample") == mine


def test_the_parts_of_a_schedule_write_its_expression(app):
    editor = ScheduleEditor()
    assert editor.value == "@daily"
    editor.time.setTime(QTime(2, 30))
    assert editor.value == "30 2 * * *"

    def every(item):
        editor.every.setCurrentText(item)
        editor.every.activated.emit(0)

    every(Every.WEEK)
    assert editor.value == "30 2 * * 1"
    editor.weekdays[5].click()
    assert editor.value == "30 2 * * 1,5"
    # The color tells the days that are chosen.
    role = QPalette.ColorRole
    marked = editor.palette().color(role.Highlight)
    assert [
        day
        for day, button in editor.weekdays.items()
        if button.palette().color(role.Button) == marked
    ] == [1, 5]
    assert "Next runs" in editor.preview.text()
    every(Every.MONTH)
    editor.day.setValue(15)
    assert editor.value == "30 2 15 * *"
    every(Every.HOUR)
    editor.minute.setValue(5)
    assert editor.value == "5 * * * *"
    every(Every.NEVER)
    assert editor.value == "none"
    assert editor.cron.isHidden()
    every(Every.CUSTOM)
    assert editor.value == "0 0 * * *"


@pytest.mark.parametrize(
    ("expression", "every", "says"),
    [
        ("0 4 * * 1-5", Every.WEEK, "Next runs"),
        ("*/10 * * * *", Every.CUSTOM, "Next runs"),
        ("0 0 31 2 *", Every.CUSTOM, "It never runs"),
        ("0 0 * *", Every.CUSTOM, "has 5 fields"),
        ("0 25 * * *", Every.CUSTOM, "'25' is not valid as the hour"),
    ],
)
def test_an_expression_shows_its_parts(app, expression, every, says):
    editor = ScheduleEditor()
    editor.cron.setText(expression)
    editor.cron.textEdited.emit(expression)
    assert editor.every.currentText() == every
    assert says in editor.preview.text()
    assert editor.value == expression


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


def turn(canvas, wheel, sideways=0):
    place = QPointF(5, 5)
    event = QWheelEvent(
        *(place, place, QPoint(), QPoint(sideways, wheel)),
        *(Qt.MouseButton.NoButton, Qt.KeyboardModifier.NoModifier),
        *(Qt.ScrollPhase.NoScrollPhase, False),
    )
    canvas.wheelEvent(event)


@pytest.fixture
def canvas(app):
    """A drawing that fits in its window, and is smaller than its real size."""
    lanes = [
        flow.Lane(f"t{n}", "T", [flow.Box(f"{n}{c}", "A", [], c) for c in range(5)])
        for n in range(6)
    ]
    found = Steps()
    found.resize(500, 300)
    found.show()
    found.draw(flow.Flow(lanes, []), {})
    yield found
    found.close()


def size(canvas):
    return canvas.transform().m11()


def sees_it_all(canvas):
    """Whether the whole drawing is in the window."""
    shown = canvas.mapToScene(canvas.viewport().rect()).boundingRect()
    return shown.adjusted(-2, -2, 2, 2).contains(canvas.sceneRect())


def test_the_wheel_zooms_and_never_loses_the_drawing(canvas):
    smallest = size(canvas)
    assert smallest < 1
    assert sees_it_all(canvas)
    for _ in range(3):
        turn(canvas, 120)
    larger = size(canvas)
    assert larger > smallest
    turn(canvas, 0, sideways=40)  # a touchpad
    assert size(canvas) == larger
    for _ in range(50):
        turn(canvas, -120)
    assert size(canvas) == pytest.approx(smallest)
    assert sees_it_all(canvas)
    for _ in range(50):
        turn(canvas, 120)
    assert size(canvas) == pytest.approx(3)
    canvas.resize(450, 280)
    assert size(canvas) == pytest.approx(3)


def test_the_window_grows_over_a_small_zoom(canvas):
    canvas.zoom(1.05)
    canvas.resize(1000, 600)
    assert sees_it_all(canvas)


def test_the_buttons_move_over_the_drawing(canvas):
    def enabled():
        return {name for name, item in canvas.buttons.items() if item.isEnabled()}

    assert enabled() == {"Zoom in"}
    for _ in range(6):
        canvas.buttons["Zoom in"].click()
    assert enabled() == set(canvas.buttons)
    across, along = canvas.horizontalScrollBar(), canvas.verticalScrollBar()
    for name, bar, way in (
        ("Move to the right", across, 1),
        ("Move to the left", across, -1),
        ("Move down", along, 1),
        ("Move up", along, -1),
    ):
        before = bar.value()
        canvas.buttons[name].click()
        assert (bar.value() - before) * way > 0
    while canvas.buttons["Move up"].isEnabled():
        canvas.buttons["Move up"].click()
    assert along.value() == along.minimum()
    canvas.buttons["Zoom out"].click()
    canvas.buttons["Show it all"].click()
    assert sees_it_all(canvas)
    assert enabled() == {"Zoom in"}


def test_a_pinch_zooms(canvas):
    before = size(canvas)
    place = QPointF(5, 5)
    for kind in (Qt.NativeGestureType.ZoomNativeGesture, Qt.NativeGestureType(0)):
        event = QNativeGestureEvent(
            *(kind, QPointingDevice.primaryPointingDevice(), 2),
            *(place, place, place, 0.2, QPointF()),
        )
        canvas.viewportEvent(event)
    assert size(canvas) == pytest.approx(before * 1.2)


def test_explore_the_data(shown, monkeypatch, tmp_path):
    shown.actions_by_name["Data"].trigger()
    wait(lambda: shown.job is None)
    page = shown.data
    assert shown.pages.currentWidget() is page
    assert "yet: run a pipeline" in page.tables_note.text()
    assert page.schema.isHidden()
    page.sql.setPlainText("SELECT 1")
    page.run_button.click()
    wait(lambda: shown.job is None)
    assert "no data yet" in page.problem.text()
    assert page.note.text() == ""

    page.databases.setCurrentText("shop_db")
    page.databases.activated.emit(1)
    wait(lambda: shown.job is None)
    assert not page.schema.isHidden()
    first, second = page.tables.tables
    assert [first.text(0), second.text(0)] == ["customers", "orders"]
    assert page.layers == {}
    page.filter.setText("ord")
    assert first.isHidden()
    assert page.tables_note.text() == "1 of 2 tables"
    page.filter.clear()

    page.sql.setPlainText("mine")
    page.tables.itemClicked.emit(first, 0)
    assert page.sql.toPlainText() == "SELECT *\nFROM customers"
    page.tables.itemDoubleClicked.emit(first, 0)
    assert page.stop_button.isEnabled()
    page.run()  # one at a time
    wait(lambda: shown.job is None)
    assert page.note.text() == "1 row"
    assert page.rows.horizontalHeaderItem(1).text() == "name"
    assert page.rows.item(0, 1).text() == "ana"
    page.sql.undo()
    assert page.sql.toPlainText() == "mine"

    # A new connection is there, and the chosen one stays.
    shown.connections.set("another", {"type": "sqlite", "path": "x.db"})
    monkeypatch.setattr(dialogs.ConnectionDialog, "exec", lambda _: 1)
    shown.set_connection()
    assert page.databases.currentText() == "shop_db"
    assert page.databases.count() == 3
    shown.show_home()
    shown.explore()  # nothing to read again
    assert shown.job is None

    page.run()
    page.stop_button.click()
    wait(lambda: shown.job is None)
    assert page.problem.text() in {
        "It was cancelled",
        "Write one query, which starts with SELECT or WITH",
    }
    shown.open_project(shown.project)
    assert page.databases.count() == 0


def test_copy_the_rows(app):
    table = RowsTable()
    table.show_rows(TextRows(["a", "b"], [["x\ty", None], ["2", "z"]], False))
    table.selectAll()
    event = QKeyEvent(QEvent.Type.KeyPress, Qt.Key.Key_C, CONTROL)
    table.keyPressEvent(event)
    assert app.clipboard().text() == "x y\tNULL\n2\tz"
    table.setCurrentCell(0, 0)
    table.keyPressEvent(
        QKeyEvent(QEvent.Type.KeyPress, Qt.Key.Key_Down, Qt.KeyboardModifier(0))
    )
    assert table.currentRow() == 1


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


def test_the_log_is_of_the_pipeline_that_shows(shown, monkeypatch):
    create(shown, monkeypatch, "rdbms_ingestion", "sales", {"source": "shop_db"})
    first = shown.pipeline
    shown.run_day(DAY)
    wait(lambda: shown.job is None)
    assert "run finished" in shown.work.runs.log.text.toPlainText()

    create(shown, monkeypatch, "data_vault", "vault", {"from_pipeline": ("sales",)})
    assert shown.pipeline != first
    assert "run finished" not in shown.work.runs.log.text.toPlainText()

    shown.sidebar.choose(Place(PlaceKind.PIPELINE, first, first))
    wait(lambda: shown.job is None)
    assert "run finished" in shown.work.runs.log.text.toPlainText()


def test_change_a_pipeline_in_yaml(shown, monkeypatch):
    create(shown, monkeypatch, "rdbms_ingestion", "sales", {"source": "shop_db"})
    text = shown.work.text
    shown.work.tabs.setCurrentWidget(text)
    assert text.path == shown.pipeline
    before = text.editor.toPlainText()
    wrong = before.replace("schedule:", "scheduel:")
    assert wrong != before
    text.editor.setPlainText(wrong)
    text.editor.document().setModified(True)

    # A run, and closing the window, would not see what is not saved.
    shown.told.clear()
    shown.validate()
    shown.run()
    assert [title for title, _ in shown.told] == ["The text is not saved"] * 2
    questions = []
    monkeypatch.setattr(
        QMessageBox, "question", lambda _, *words: questions.append(words)
    )
    shown.close()
    assert shown.isVisible()
    assert "sales/composition.yaml has changes" in questions[0][1]

    text.save()
    assert not text.save_button.isEnabled()  # it is busy
    wait(lambda: shown.job is None)
    assert "unknown key 'scheduel'" in shown.work.problem.toPlainText()
    text.editor.setPlainText(before.replace("sales", "sold"))
    text.editor.document().setModified(True)
    text.save()
    wait(lambda: shown.job is None)
    assert shown.plans[0]["dag_id"] == "sold"


def test_change_the_text_of_the_environment_and_of_a_file(shown):
    path = shown.project / "environment.yaml"
    shown.sidebar.choose(Place(PlaceKind.ENVIRONMENT, path))
    page = shown.environment
    name = page.editors[("name",)].text()
    editor = page.text.editor
    editor.setPlainText(editor.toPlainText().replace(f"name: {name}", "name: mine"))
    editor.document().setModified(True)
    page.text.save()
    assert page.editors[("name",)].text() == "mine"
    assert shown.statusBar().currentMessage() == "The environment was saved"
    readme = shown.project / "README.md"
    shown.sidebar.choose(Place(PlaceKind.FILE, readme))
    shown.file.text.editor.insertPlainText("Ours. ")
    shown.file.text.save()
    assert readme.read_text(encoding="utf-8").startswith("Ours. ")
    assert shown.statusBar().currentMessage() == "README.md was saved"


def test_the_columns_of_a_query_are_proposed(shown):
    page = shown.data
    shown.explore()
    wait(lambda: shown.job is None)
    page.databases.setCurrentText("shop_db")
    page._changed()
    wait(lambda: shown.job is None)
    page.sql.setPlainText("SELECT * FROM orders o WHERE o.")
    page.sql.moveCursor(QTextCursor.MoveOperation.End)
    page.sql.setFocus()
    page.sql.complete()
    assert shown.job is None  # the window goes on
    wait(lambda: page.names.columns)
    assert page.names.columns["orders"][0] == ("id", "integer")
    page.sql.complete()
    assert page.sql.popup.isVisible()
    page.sql.accept_word()
    assert page.sql.toPlainText().endswith("o.id")
    # The answer about another database is not of use.
    page.show_columns(jobs.ReadColumns(Database("other"), ()), {"x": []})
    assert "x" not in page.names.columns
