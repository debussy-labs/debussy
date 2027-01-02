"""The forms of the desktop app, and the drawing of a pipeline, without Qt."""

import ast
import datetime as dt
import re
from pathlib import Path

import pytest

from debussy.application.new.pipeline import PIPELINE_TYPES
from debussy.interface import gui
from debussy.interface.gui.connections import Connections
from debussy.interface.gui.drawing.flow import Box, flow
from debussy.interface.gui.forms import FormError, forms, labels, read

DAY = dt.date(2026, 1, 1)
FORMS = {form.type: form for form in forms()}
#: The modules of Qt that the app uses, all of them under the LGPL (ADR-0057).
QT = {"PySide6.QtCore", "PySide6.QtGui", "PySide6.QtWidgets"}


def test_every_type_of_pipeline_has_a_form():
    assert set(FORMS) == set(PIPELINE_TYPES)


def test_the_app_uses_only_qt_modules_under_the_lgpl():
    used = set()
    for path in Path(gui.__file__).parent.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.ImportFrom) and node.module:
                used.add(node.module)
            elif isinstance(node, ast.Import):
                used.update(alias.name for alias in node.names)
    assert {name for name in used if name.startswith("PySide6")} == QT


def test_a_form_gives_a_request_without_the_empty_fields():
    given = read(
        FORMS["synthetic_to_rdbms"],
        " shop ",
        "@daily",
        DAY,
        {"destination_type": "sqlite", "connection": " shop_db "},
        [
            {"name": "people", "columns": "name text", "rows": "5", "per_day": "1.5"},
            {"name": "orders", "columns": "total int", "per_parent": "1-5", "rows": ""},
        ],
    )
    assert given.id == "shop"
    assert given.start_date == DAY
    assert given.movement_defaults == {
        "destination_type": "sqlite",
        "connection": "shop_db",
    }
    people, orders = given.movements
    assert (people["rows"], people["per_day"]) == (5, 1.5)
    assert "rows" not in orders


def test_one_or_more_ingestions():
    def given(kind, value):
        return read(FORMS[kind], "x", "", DAY, {"from_pipeline": value})

    assert given("sql_transformation", "a").from_pipeline == ("a",)
    assert given("data_vault", ("a", "b")).from_pipeline == ("a", "b")
    assert given("data_vault", ("a",)).schedule == "none"


@pytest.mark.parametrize(
    ("kind", "name", "values", "movements", "message"),
    [
        ("rdbms_ingestion", "", {}, [], "the name of the pipeline"),
        ("rdbms_ingestion", "x", {}, [], "Fill in “Source”"),
        ("dimensional_model", "x", {}, [], "“Ingestions to read” or “Or a data vault”"),
        ("bigquery_ingestion", "x", {}, [], "needs a table in the list"),
        ("bigquery_ingestion", "x", {}, [{}], "Table 1: Fill in “Name”"),
        (
            "synthetic_to_rdbms",
            "x",
            {"destination_type": "sqlite", "connection": "c"},
            [{"name": "a", "columns": "b int", "rows": "many"}],
            "Table a: “Rows at the start” is a number, not 'many'",
        ),
    ],
)
def test_a_form_says_what_is_missing(kind, name, values, movements, message):
    with pytest.raises(FormError, match=re.escape(message)):
        read(FORMS[kind], name, "@daily", DAY, values, movements)


def test_the_labels_name_the_fields_of_a_request():
    found = labels()
    assert found["source"] == "“Source”"
    assert {"movements", "schedule", "dbt_project", "columns"} <= set(found)


def test_the_connections_are_kept_in_memory(monkeypatch):
    monkeypatch.setenv("DEBUSSY__CONNECTION__CRM", "{}")
    connections = Connections()
    connections.set(
        "shop-db",
        {"type": "mysql", "host": "h", "port": "3306", "user": ""},
        '{"ssl": true}',
    )
    assert connections.names() == ["crm", "shop_db"]
    assert connections.settings("shop_db") == {
        "type": "mysql",
        "host": "h",
        "port": 3306,
        "ssl": True,
    }
    assert connections.settings("crm") == {}


@pytest.mark.parametrize(
    ("name", "settings", "others", "message"),
    [
        (" ", {}, "", "the name of the connection"),
        ("a", {"port": "x"}, "", "The port is a number"),
        ("a", {}, "[1]", "a JSON object"),
        ("a", {}, "{", "a JSON object"),
    ],
)
def test_a_connection_that_is_wrong(name, settings, others, message):
    with pytest.raises(Exception, match=message):
        Connections().set(name, settings, others)


def _task(task_id, group, *upstream):
    return {"id": task_id, "group": group, "upstream": list(upstream)}


def test_a_flow_has_a_lane_for_each_movement():
    plan = {
        "dag_id": "shop",
        "groups": {
            "IngestionMovement_a": {"parent": None},
            "IngestionMovement_a.StartPhrase": {"parent": "IngestionMovement_a"},
            "IngestionMovement_a.StartPhrase.M": {
                "parent": "IngestionMovement_a.StartPhrase"
            },
            "IngestionMovement_a.SendHTTPFilePhrase": {"parent": "IngestionMovement_a"},
            "DbtMovement": {"parent": None},
        },
        "tasks": [
            _task("one", "IngestionMovement_a.StartPhrase.M"),
            _task("two", "IngestionMovement_a.StartPhrase", "one"),
            _task("three", "IngestionMovement_a.SendHTTPFilePhrase", "two"),
            _task("DbtMovement.run", "DbtMovement", "three"),
            _task("alone", None),
        ],
    }
    drawn = flow(plan)
    assert [lane.title for lane in drawn.lanes] == ["a", "Dbt", "shop"]
    start, send = drawn.lanes[0].boxes
    assert (start.title, start.tasks, start.column) == ("Start", ["one", "two"], 0)
    assert (send.title, send.column) == ("Send http file", 1)
    assert drawn.lanes[1].boxes[0].column == 2
    assert drawn.arrows == [(start.id, send.id), (send.id, "DbtMovement.run")]


@pytest.mark.parametrize(
    ("states", "expected"),
    [
        ({}, "waiting"),
        ({"a": "running"}, "running"),
        ({"a": "success"}, "running"),
        ({"a": "success", "b": "success"}, "success"),
        ({"a": "success", "b": "failed"}, "failed"),
        ({"a": "failed", "b": "upstream_failed"}, "failed"),
    ],
)
def test_the_state_of_a_box(states, expected):
    assert Box("x", "X", ["a", "b"]).state(states) == expected
