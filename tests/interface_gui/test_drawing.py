"""The drawing of the tables of a model, on a screen that Qt keeps in memory."""

import os

import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
pytest.importorskip("PySide6.QtWidgets", exc_type=ImportError)

from PySide6.QtCore import QPointF
from PySide6.QtWidgets import QApplication

from debussy.application.modeling.diagram import (
    Column,
    Diagram,
    DiagramTable,
    Relation,
    Role,
)
from debussy.interface.gui import theme
from debussy.interface.gui.drawing import tables as drawing
from debussy.interface.gui.pages.model import DiagramPanel
from debussy.interface.gui.theme import Theme

KEY = Column("id", "integer", is_key=True)
SHOP = Diagram(
    (
        DiagramTable("orders", Role.FACT, (KEY, Column("Customer"), Column("note"))),
        DiagramTable("customers", Role.DIMENSION, (KEY, Column("name", "text"))),
        DiagramTable("x" * 90, Role.TABLE, ()),
    ),
    (Relation("orders", "customer", "customers"), Relation("orders", "id", "orders")),
    left_out=3,
)


@pytest.fixture
def panel(monkeypatch):
    app = QApplication.instance() or QApplication([])
    shown = DiagramPanel()
    shown.resize(900, 600)
    shown.show()
    shown.show_diagram(SHOP)
    app.processEvents()
    yield shown
    shown.close()
    theme.apply(Theme.SYSTEM)


def test_the_tables_are_drawn(panel):
    tables = panel.tables
    assert set(tables.items_by_name) == {"orders", "customers", "x" * 90}
    assert tables.items_by_name["x" * 90].width == drawing._MOST_WIDTH
    assert panel.note.text().startswith("3 more tables")
    assert not panel.grab().isNull()
    light = tables.color_of(Role.FACT)
    theme.apply(Theme.DARK)
    QApplication.processEvents()
    assert tables.color_of(Role.FACT).lightness() < light.lightness()
    assert set(tables.items_by_name) == {"orders", "customers", "x" * 90}


def test_only_the_keys(panel):
    def names():
        return [column.name for column in panel.tables.items_by_name["orders"].columns]

    assert names() == ["id", "Customer", "note"]
    panel.only_keys.click()
    assert names() == ["id", "Customer"]
    many = Diagram(tuple(DiagramTable(str(n), Role.HUB, (KEY,)) for n in range(20)))
    panel.show_diagram(many, "No line")
    assert panel.only_keys.isChecked()
    assert panel.note.text() == "No line"


def test_a_line_follows_the_table_that_moves(panel):
    tables = panel.tables
    line = tables._lines[0]
    customers, orders = (tables.items_by_name[n] for n in ("customers", "orders"))
    for x in (orders.pos().x() + 900, orders.pos().x() - 900, orders.pos().x()):
        customers.setPos(QPointF(x, 700))
        box = line.path().boundingRect().adjusted(-1, -1, 1, 1)
        assert box.contains(customers.side("id", right=x <= orders.pos().x()))
    # The tables stay where the user put them when the theme changes.
    place = customers.pos()
    tables.draw_again()
    assert tables.items_by_name["customers"].pos() == place


def test_choose_a_table(panel):
    tables = panel.tables
    chosen = []
    tables.selected.connect(chosen.append)
    tables.choose("customers")
    assert chosen[-1] == "customers"
    assert [line.pen().width() for line in tables._lines] == [2, 1]
    assert not panel.grab().isNull()
    tables.draw_again()
    assert tables.chosen == "customers"
    tables.choose("")
    assert chosen[-1] == ""


def test_a_text_in_place_of_the_diagram(panel):
    panel.show_text("Reading...")
    assert not panel.only_keys.isEnabled()
    panel.tables.show_columns(True)
    theme.apply(Theme.DARK)
    assert panel.tables._message == "Reading..."
    panel.show_diagram(Diagram(()))
    assert panel.tables._message == "There is no table to draw"
