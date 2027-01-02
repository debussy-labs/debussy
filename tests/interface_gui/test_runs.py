"""The page of the runs, on a screen that Qt keeps in memory."""

import datetime as dt
import os

import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
pytest.importorskip("PySide6.QtWidgets", exc_type=ImportError)

from PySide6.QtWidgets import QApplication, QFileDialog

from debussy.application.history import runs_folder
from debussy.application.runs import log_of
from debussy.core.contracts.tasks import RunContext
from debussy.core.local import LOCAL_HOME_VARIABLE
from debussy.interface.gui.pages.runs import timeline, words
from debussy.interface.gui.pages.runs.log import PROBLEMS, LogView
from debussy.interface.gui.pages.runs.page import RunsPage
from debussy.orchestrator.local import RunResult, TaskRun, TaskState

NOW = dt.datetime(2027, 1, 2, 13, 20, tzinfo=dt.UTC)
LOG = (
    "2027-01-02 13:20:00,000 INFO debussy.run run started\n"
    "2027-01-02 13:20:01,000 ERROR debussy.run task failed\n"
    "Traceback (most recent call last):\n"
    "2027-01-02 13:20:02,000 INFO debussy.run run finished\n"
)


@pytest.fixture(scope="module")
def app():
    return QApplication.instance() or QApplication([])


def after(seconds):
    return NOW + dt.timedelta(seconds=seconds)


def task(name, start, end, state=TaskState.SUCCESS, **more):
    times = (
        None if start is None else after(start),
        None if end is None else after(end),
    )
    return TaskRun(name, state, 1, *times, **more)


def run(*tasks, run_id="r1", ended=60.0, **more):
    context = RunContext(logical_date=NOW, run_id=run_id, dag_id="shop")
    end = None if ended is None else after(ended)
    return RunResult("shop", run_id, context, list(tasks), NOW, end, **more)


COPY = "DataIngestionMovement_orders.IngestionSourceToRawVaultStoragePhrase.M.copy"
LOAD = "DataIngestionMovement_orders.RawVaultStorageLoadToDataWarehouseRawPhrase.load"
OTHER = "TransformationMovement_hub.WarehouseTransformationPhrase.run_query"
WORKED = (
    task(COPY, 0, 40, result={"rows": 4310}, action="rdbms.to_storage"),
    task(LOAD, 45, 50, result="4310", action="warehouse.load"),
    task(OTHER, 50, 60, result="8", action="warehouse.query"),
)


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.delenv(LOCAL_HOME_VARIABLE, raising=False)
    return tmp_path


def save(project, result, log=LOG):
    path = result.write(runs_folder(project) / f"shop/{result.run_id}.json")
    if log:
        log_of(path).write_text(log, encoding="utf-8")
    return path


def test_the_words():
    assert [words.duration(s) for s in (0, 0.44, 9.96, 41, 134, 3900)] == [
        *("< 0.1 s", "0.4 s", "10.0 s", "41 s", "2 min 14 s", "1 h 05 min")
    ]
    noon = NOW.astimezone().replace(hour=12, minute=0)
    for days, says in ((0, "Today, 12:00"), (1, "Yesterday, 12:00")):
        assert words.moment(noon - dt.timedelta(days=days), noon) == says
    assert words.moment(noon - dt.timedelta(days=3), noon) == "30 Dec 2026, 12:00"
    assert words.moment(noon + dt.timedelta(days=3), noon) == "5 Jan, 12:00"
    assert words.scale(1.0)[1] == (0.2, "0.2 s")
    assert [text for _, text in words.scale(134)][-1] == "2:00"
    assert words.scale(7300)[-1][1] == "2:00:00"
    assert words.scale(10**7)[1][0] == 86400
    assert words.place(task("alone", 0, 1)) == "alone"
    assert words.seconds_of(RunResult("x", "r", WORKED)) == 0.0


def test_the_bars():
    orders, copy, load, hub = timeline.bars(run(*WORKED))
    assert (orders.label, orders.kind, orders.parts) == ("orders", None, [(0, 50)])
    assert (copy.kind, copy.parts, load.kind) == (timeline.COPY, [(0, 40)], "Write")
    assert (hub.label, hub.kind, hub.seconds) == ("hub", timeline.WRITE, 10)
    # A task that only marks the start does not make its step look long.
    marks = task(f"{COPY}_begin", 0, 0.001)
    found = timeline.bars(run(marks, task(COPY, 30, 40)))
    assert found[0].parts == [(30, 40)]
    going = run(task(COPY, 0, None, TaskState.RUNNING), ended=None)
    assert timeline.bars(going, after(5))[0].parts == [(0, 5)]
    failed = run(task(COPY, 0, 1, TaskState.FAILED))
    assert timeline.bars(failed)[0].kind == timeline.STOPPED
    assert timeline.bars(RunResult("x", "r", going.context)) == []


def test_the_page_of_a_pipeline(app, project):
    page = RunsPage()
    page.show_runs(project, ["shop"])
    assert page.pages.currentWidget() is page.nothing
    assert page.chosen() is None

    save(project, run(*WORKED))
    stopped = task(COPY, 90, 95, TaskState.FAILED, error="no driver")
    late = run(stopped, task(LOAD, None, None, TaskState.NOT_RUN), run_id="r2")
    late.started_at, late.ended_at = after(90), after(95)
    save(project, late, log="")
    page.show_runs(project, ["shop"])
    page.resize(900, 600)
    page.show()
    titles = [page.names.item(row).text().split("\n") for row in (0, 1)]
    assert titles[0][1:] == [
        *("Failed · 5.0 s", "at orders: Extract from the source"),
    ]
    assert titles[1][1:] == ["Worked · 1 min 00 s", "4,318 rows"]
    assert page.problem.text() == "orders: Extract from the source. no driver"
    assert page.resume_button.isVisibleTo(page)
    # It has no log: the file was not kept.
    assert "has no log" in page.log.text.placeholderText()
    assert not page.log.save_button.isEnabled()

    page.names.setCurrentRow(1)
    numbers = page.summary.numbers
    assert numbers["Rows read"].value.text() == "4,310"
    assert numbers["Tasks"].value.text() == "3 of 3"
    assert page.summary.tables.topLevelItem(0).text(2) == "4,310"
    assert not page.resume_button.isVisibleTo(page)
    page.tabs.setCurrentWidget(page.timeline)
    assert not page.grab().isNull()
    assert page.timeline.longest.text().startswith(
        "The longest step is “Extract from the source” of orders: 40 s of 1 min 00 s."
    )
    page.timeline.show_run(run())
    assert page.timeline.longest.text() == "No step ran."


def test_the_run_of_the_window_shows_as_it_goes(app, project):
    save(project, run(*WORKED))
    page = RunsPage()
    page.show_runs(project, ["shop"])
    page.logged()  # of something else
    page.ended()
    page.follow()
    going = run(task(COPY, 90, None, TaskState.RUNNING), run_id="r2", ended=None)
    going.tasks.append(task(LOAD, None, None, TaskState.NOT_RUN))
    going.started_at = after(90)
    path = save(project, going)
    page.went_on()
    assert page.names.currentRow() == 0
    assert page.state.text() == "Running"
    row = page.summary.tables.topLevelItem(0)
    row.setExpanded(True)
    assert [row.child(n).text(4) for n in (0, 1)] == ["Running", ""]

    with log_of(path).open("a", encoding="utf-8") as file:
        file.write("2027-01-02 13:20:03,000 INFO x more\nhalf")
    page.logged()
    page.log.read_more()
    assert page.log.text.toPlainText().endswith("x more\n")
    going.tasks[0] = task(COPY, 90, 92, result={"rows": 3, "path": "x"})
    save(project, going, log="")
    page.went_on()
    row = page.summary.tables.topLevelItem(0)
    assert (row.text(1), row.isExpanded()) == ("3", True)
    going.cancelled, going.ended_at = True, after(95)
    save(project, going, log="")
    page.went_on()
    assert page.state.text() == "Cancelled"
    assert page.resume_button.text() == "Continue from where it stopped"
    page.ended()
    assert len(page.runs) == 2


def test_the_log(app, tmp_path, monkeypatch):
    path = tmp_path / "r.log"
    path.write_text(LOG, encoding="utf-8")
    view = LogView()
    view.show_file(path)
    view.find_next()
    for words_, says in (("debussy.run run finished", ""), ("nope", "Not found")):
        view.words.setText(words_)
        view.find_next()
        view.find_next()
        assert view.found.text() == says
    view.go_to_error()
    assert view.text.textCursor().selectedText().endswith("task failed")
    view.shown.setCurrentText(PROBLEMS)
    assert view.text.toPlainText() == "".join(LOG.splitlines(keepends=True)[1:3])
    with path.open("a", encoding="utf-8") as file:
        file.write("2027-01-02 13:20:03,000 WARNING x careful\n")
    view.read_more()
    assert view.text.toPlainText().endswith("careful\n")

    copy = tmp_path / "copy.log"
    for chosen in ("", str(copy)):
        monkeypatch.setattr(
            QFileDialog, "getSaveFileName", lambda *_, chosen=chosen: (chosen, "")
        )
        view.save()
    assert copy.read_text(encoding="utf-8").startswith(LOG)
    view.show_file(None)
    view.go_to_error()
    assert not view.error_button.isEnabled()
