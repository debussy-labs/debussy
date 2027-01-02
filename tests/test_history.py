"""The runs that a project keeps."""

import logging
from datetime import UTC, datetime, timedelta

from debussy.application.history import (
    movements,
    runs_folder,
    saved_runs,
    stopped_at,
)
from debussy.application.runs import _log_to, log_of
from debussy.core.contracts.tasks import RunContext
from debussy.core.local import LOCAL_HOME_VARIABLE
from debussy.orchestrator.local import RunResult, TaskRun, TaskState

START = datetime(2027, 1, 2, tzinfo=UTC)


def result(*tasks, run_id="r", hour=0):
    begin = START + timedelta(hours=hour)
    context = RunContext(logical_date=START, run_id=run_id, dag_id="shop")
    return RunResult("shop", run_id, context, list(tasks), begin, begin)


def done(name, value, action=None):
    return TaskRun(name, TaskState.SUCCESS, 1, START, START, value, action=action)


def rows(*tasks):
    (movement,) = movements(result(*tasks))
    return movement.rows_read, movement.rows_written


def test_the_rows_of_a_movement():
    copy = done("M_a.P.copy", {"rows": 3, "path": "x"}, "rdbms.to_storage")
    load = done("M_a.Q.load", "3", "warehouse.load")
    assert rows(copy, load) == (3, 3)
    # An older summary has no actions.
    assert rows(done("M_a.P.c", {"rows": 3, "path": "x"}), done("M_a.Q.l", "2")) == (
        3,
        2,
    )
    assert rows(done("M_a.P.c", {"rows": 3, "files": 1, "table": "t"})) == (None, 3)
    assert rows(done("M_a.P.c", {"rows": 4, "table": "t"})) == (None, 4)
    # The ones that got to the destination, and not the ones on their way.
    query = done("M_a.P.q", "9", "warehouse.query")
    staged = done("M_a.P.s", {"rows": 9}, "storage.to_rdbms")
    assert rows(query, staged) == (None, 9)
    assert rows(query, staged, done("M_a.P.m", {"rows": 7}, "rdbms.merge"))[1] == 7
    made = {"created": 5, "updated": 1, "deleted": 0}
    assert rows(done("M_a.P.g", made, "synthetic.generate")) == (None, 6)
    # A job that does not say, and a task of the user with a number.
    assert rows(done("M_a.P.q", "job_1", "warehouse.query")) == (None, None)
    assert rows(done("M_a.P.q", {"x": True})) == (None, None)


def test_the_movements_and_their_steps():
    begin = done("M_a.StartPhrase.S.begin", {})
    going = TaskRun("M_a.P.two", TaskState.RUNNING, 1, START)
    found, alone = movements(
        result(begin, done("M_a.P.one", None), going, done("x", 1))
    )
    (step,) = found.steps
    assert (step.name, [task.task_id for task in step.tasks]) == (
        "P",
        ["M_a.P.one", "M_a.P.two"],
    )
    assert step.started_at == START
    assert step.ended_at is None
    assert alone.steps[0].ended_at == START
    assert alone.name == "shop"
    assert stopped_at(result(begin, going)) is going


def test_the_newest_runs_come_first(tmp_path, monkeypatch):
    monkeypatch.delenv(LOCAL_HOME_VARIABLE, raising=False)
    folder = runs_folder(tmp_path)
    assert saved_runs(tmp_path) == []
    for hour, name in ((2, "late"), (1, "early")):
        result(run_id=name, hour=hour).write(folder / "shop" / f"{name}.json")
    result(run_id="else", hour=3).write(folder / "other/else.json")
    (folder / "shop/broken.json").write_text("{", encoding="utf-8")
    (folder / "shop/list.json").write_text("[]", encoding="utf-8")
    assert [r.result.run_id for r in saved_runs(tmp_path)] == ["else", "late", "early"]
    found = saved_runs(tmp_path, ["shop"])
    assert [r.result.run_id for r in found] == ["late", "early"]
    assert found[0].log() is None
    log_of(found[0].summary).write_text("x", encoding="utf-8")
    assert found[0].log() == "x"

    monkeypatch.setenv(LOCAL_HOME_VARIABLE, str(tmp_path / "home"))
    assert runs_folder(tmp_path) == tmp_path / "home/runs"


def test_the_log_goes_to_a_file(tmp_path):
    path = tmp_path / "new/r.log"
    logger = logging.getLogger("debussy.test")
    for again in (False, True):
        with _log_to(path, again=again):
            logger.warning("hello")
    assert path.read_text(encoding="utf-8").count("WARNING debussy.test hello") == 2
    with _log_to(path, again=False):
        pass
    assert path.read_text(encoding="utf-8") == ""
    with _log_to(tmp_path, again=False):  # not a file, such as /dev/null
        logger.warning("hello")
