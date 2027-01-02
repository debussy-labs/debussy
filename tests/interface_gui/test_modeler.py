"""The editor of a model, on a screen that Qt keeps in memory."""

import os
import shutil
from dataclasses import replace
from pathlib import Path

import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
pytest.importorskip("PySide6.QtWidgets", exc_type=ImportError)

from PySide6.QtCore import QPointF, Qt
from PySide6.QtTest import QTest
from PySide6.QtWidgets import QApplication, QTableWidgetItem

from debussy.application.errors import ApplicationError
from debussy.application.modeling.draft import RawColumns, read_draft
from debussy.interface.gui.pages.columns import ModelColumns, SourceColumns
from debussy.interface.gui.pages.modeler import ModelPage

EXAMPLES = Path(__file__).parents[2] / "examples"
HEADER = "pipeline: {id: shop, start_date: {year: 2026, month: 1, day: 1}}\n"
VAULT = f"""\
composition_type: data_vault
name: shop
{HEADER}\
updated_at: changed_at
sources:
  crm: {{keys: {{customer: id, city: city_id}}}}  # the first
  sales: {{keys: {{sale: sale_id, customer: client, city: city}}}}
  cities: {{updated_at: null}}
links:
  sale: {{from: sales, keys: [sale, customer], driving: [sale]}}
satellites:
  customer: {{from: crm, key: customer, columns: [name, zone], references: {{zone: zone}}}}
  sale: {{from: sales, link: sale, columns: [total]}}
reference_tables:
  zone: {{from: cities, key: zone_id, columns: [name]}}
"""
STAR = f"""\
composition_type: dimensional_model
name: shop
{HEADER}\
sources:
  customers: {{table: crm, key: id}}
  sales: {{table: sales, key: sale_id, references: {{client: customers}}}}
dimensions:
  customer: {{from: customers, columns: [customers.name]}}
facts:
  sale: {{from: sales, columns: [sales.total]}}
"""
RAW = {
    "crm": ("id", "name", "zone", "city_id"),
    "sales": ("sale_id", "client", "city", "total"),
    "new": ("new_id", "name"),
}
LEFT = Qt.MouseButton.LeftButton


@pytest.fixture
def page(tmp_path):
    """A page that shows the model of a text."""
    QApplication.instance() or QApplication([])
    shutil.copy(EXAMPLES / "environment.yaml", tmp_path)
    found = ModelPage()
    found.resize(1000, 700)
    found.show()

    def show(text, name="shop"):
        path = tmp_path / f"pipelines/{name}/composition.yaml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8", newline="\n")
        raw = {table: RawColumns(columns) for table, columns in RAW.items()}
        found.show_draft(replace(read_draft(path), raw=raw))
        QApplication.processEvents()
        return found

    yield show
    found.close()


def choose(page, name):
    page.panel.tables.choose(name)
    return page.form


def add(page, text):
    """The form of a new table, from the menu."""
    actions = page.add_button.menu().actions()
    next(action for action in actions if action.text() == text).trigger()
    return page.form


def pick(editor, text):
    """Choose ``text``, as a click on it does."""
    editor.setCurrentText(text)
    assert editor.currentText() == text
    editor.textActivated.emit(text)


def item(page, section, name):
    return page.draft.section(section)[name]


def drawn(page):
    return set(page.panel.tables.items_by_name)


def check(widget, name):
    (found,) = widget.findItems(name, Qt.MatchFlag.MatchExactly)
    found.setCheckState(Qt.CheckState.Checked)


def test_change_a_satellite(page):
    page = page(VAULT)
    form = choose(page, "sat_customer")
    check(form.columns, "city_id")
    form.columns.setItem(0, 1, QTableWidgetItem("full_name"))
    form.apply_button.click()
    assert item(page, "satellites", "customer") == {
        "from": "crm", "key": "customer",
        "columns": {"full_name": "name", "zone": "zone", "city_id": "city_id"},
        "references": {"zone": "zone"},
    }  # fmt: skip
    assert page.panel.tables.chosen == "sat_customer"
    assert page.form is not form

    text = page.draft.text
    page.undo_button.click()
    assert page.draft.text == VAULT
    assert not page.save_button.isEnabled()
    page.redo_button.click()
    assert page.draft.text == text
    assert page.unsaved() == [page.draft.path]
    told = []
    page.saved.connect(lambda: told.append(True))
    page.save_button.click()
    page.save()  # there is nothing to save
    assert page.draft.path.read_text(encoding="utf-8") == text
    assert told == [True]
    assert page.unsaved() == []
    page.undo()  # it goes on from what the file has
    assert page.unsaved() == [page.draft.path]
    page.undo()
    page.redo()
    page.redo()
    assert page.unsaved() == []


def test_a_form_says_what_the_model_cannot_have(page):
    page = page(VAULT)
    form = add(page, "Hub")
    form.apply_button.click()
    assert form.problem.text() == "Give it a name"
    assert page.draft.text == VAULT
    form.name.setText("new")
    form.sources["cities"].setCurrentText("id")
    form.apply_button.click()
    assert item(page, "sources", "cities")["keys"] == {"new": "id"}
    assert page.panel.tables.chosen == "hub_new"
    page.form.remove_button.click()
    assert page.draft.section("sources")["cities"] == {"updated_at": None}
    assert page.form is None


def test_what_goes_out_is_said(page):
    page = page(VAULT)
    form = choose(page, "ref_zone")
    assert form.columns.columns() == ["name"]
    choose(page, "link_sale").remove_button.click()
    assert page.problem.text().startswith("Also removed: sat_sale.")
    assert not {"link_sale", "sat_sale"} & drawn(page)
    page.undo()
    assert {"link_sale", "sat_sale"} <= drawn(page)


def test_a_link_and_what_describes_it(page):
    page = page(VAULT)
    form = add(page, "Link")
    form.name.setText("home")
    pick(form.choices["from"], "sales")
    assert form.name.text() == "home"
    lists = form.lists
    check(lists["keys"], "customer")
    check(lists["keys"], "city")
    check(lists["driving"], "customer")
    form.apply_button.click()
    wanted = {"from": "sales", "keys": ["customer", "city"], "driving": ["customer"]}
    assert item(page, "links", "home") == wanted

    form = add(page, "Satellite")
    form.name.setText("home")
    pick(form.choices["from"], "sales")
    form.of.setCurrentText("link home")
    check(form.columns, "total")
    form.apply_button.click()
    wanted = {"from": "sales", "link": "home", "columns": ["total"]}
    assert item(page, "satellites", "home") == wanted


def test_the_sources_of_a_vault(page):
    page = page(VAULT)
    assert [page.sources.item(i).text() for i in range(3)] == ["crm", "sales", "cities"]
    page.sources.itemClicked.emit(page.sources.item(2))
    assert page.form.time.currentText() == "none"
    page.form.time.setCurrentIndex(0)
    page.form.apply_button.click()
    assert item(page, "sources", "cities") == {}
    page.sources.itemClicked.emit(page.sources.item(0))
    page.form.time.setCurrentText("none")
    page.form.apply_button.click()
    keys = {"customer": "id", "city": "city_id"}
    assert item(page, "sources", "crm") == {"keys": keys, "updated_at": None}

    form = add(page, "Source")
    pick(form.name, "new")
    pick(form.time, "new_id")
    form.apply_button.click()
    assert item(page, "sources", "new") == {"updated_at": "new_id"}
    add(page, "Source").close_button.click()
    assert page.form is None


def test_a_star(page):
    page = page(STAR)
    form = add(page, "Source")
    form.name.setText("news")
    pick(form.table, "new")
    form.choices["key"].setCurrentText("new_id")
    form.references["name"].setCurrentText("customers")
    form.apply_button.click()
    wanted = {"table": "new", "key": "new_id", "references": {"name": "customers"}}
    assert item(page, "sources", "news") == wanted

    form = choose(page, "fact_sale")
    check(form.lists["dimensions"], "customer")
    form.where.setText("sales.total > 0")
    form.columns.add()
    pick(form.columns.table.cellWidget(1, 1), "customers.name")
    assert form.columns.table.item(1, 0).text() == "name"
    form.apply_button.click()
    assert item(page, "facts", "sale") == {
        "from": "sales", "columns": ["sales.total", "customers.name"],
        "dimensions": ["customer"], "where": "sales.total > 0",
    }  # fmt: skip

    form = choose(page, "dim_customer")
    form.name.setText("person")
    form.apply_button.click()
    assert item(page, "facts", "sale")["dimensions"] == ["person"]
    assert page.panel.tables.chosen == "dim_person"


def test_a_star_over_a_vault(page):
    path = EXAMPLES / "sakila_company/data_transformation/sakila_star_schema"
    page = page(STAR)
    page.show_draft(read_draft(path / "composition.yaml"))
    actions = [action.text() for action in page.add_button.menu().actions()]
    assert actions == ["Dimension", "Fact"]
    assert page.sources.count() == 0
    for name in drawn(page):
        text = page.draft.text
        choose(page, name).apply_button.click()
        assert page.draft.values == read_draft(path / "composition.yaml").values
        assert page.draft.text == text
    assert page.unsaved() == []


def test_an_example_stays_the_same_when_nothing_changes(page):
    path = EXAMPLES / "sakila_company/data_transformation/sakila_data_vault"
    page = page(VAULT)
    page.show_draft(read_draft(path / "composition.yaml"))
    for name in drawn(page):
        choose(page, name).apply_button.click()
        assert page.problem.text() == ""
    for name in page.draft.section("sources"):
        page._show_form(None, name)
        page.form.apply_button.click()
    assert page.unsaved() == []


def test_a_line_between_two_tables(page):
    page = page(VAULT)
    tables = page.panel.tables
    places = tables.places()

    def line(start, end):
        one, other = tables.items_by_name[start], tables.items_by_name[end]
        begin = tables.mapFromScene(one.pos() + one.dot)
        stop = tables.mapFromScene(other.pos() + QPointF(20, 20))
        view = tables.viewport()
        QTest.mousePress(view, LEFT, pos=begin)
        QTest.mouseMove(view, stop)
        QTest.mouseRelease(view, LEFT, pos=stop)

    line("link_sale", "hub_city")
    assert item(page, "links", "sale")["keys"] == ["sale", "customer", "city"]
    assert tables.chosen == "link_sale"
    line("sat_sale", "hub_city")
    assert "A line goes between two hubs" in page.problem.text()
    line("hub_city", "hub_city")
    assert tables.places() != {}
    assert not tables.is_arranged
    assert set(places) == drawn(page)

    hub = tables.items_by_name["hub_city"]
    begin = tables.mapFromScene(hub.pos() + QPointF(20, 20))
    QTest.mousePress(tables.viewport(), LEFT, pos=begin)
    QTest.mouseMove(tables.viewport(), begin + QPointF(40, 30).toPoint())
    QTest.mouseRelease(tables.viewport(), LEFT, pos=begin + QPointF(40, 30).toPoint())
    moved = hub.pos()
    assert tables.is_arranged
    page.undo()
    assert tables.items_by_name["hub_city"].pos() == moved


def test_the_changes_of_each_pipeline_stay(page):
    show, page = page, page(VAULT)
    choose(page, "sat_sale").remove_button.click()
    path = page.draft.path
    show(STAR, "star")
    assert drawn(page) == {"dim_customer", "fact_sale"}
    assert page.unsaved() == [path]
    page.show_draft(read_draft(path))
    assert "sat_sale" not in drawn(page)
    path.write_text(VAULT + "# by hand\n", encoding="utf-8")
    page.save()
    assert "changed by another program" in page.problem.text()
    page.show_draft(read_draft(path))  # the file wins
    assert "sat_sale" in drawn(page)
    assert page.unsaved() == []


def test_columns_that_the_project_does_not_know():
    QApplication.instance() or QApplication([])
    table = SourceColumns((), ["a"], {"a": "code"}, ["code"])
    assert table.references() == {"a": "code"}
    table.item(1, 0).setText("b")
    table.item(1, 0).setCheckState(Qt.CheckState.Checked)
    table.item(2, 0).setCheckState(Qt.CheckState.Checked)  # it has no name
    assert table.columns() == ["a", "b"]
    table.item(1, 1).setText("a")
    with pytest.raises(ApplicationError, match="Two columns have the name a"):
        table.columns()


def test_the_columns_of_a_model():
    QApplication.instance() or QApplication([])
    given = {"a": "t.a", "b": ["t.a", "t.b"], "c": {"sql": "t.a + 1"}}
    editor = ModelColumns(given, {"t": ("a", "b")})
    assert editor.columns() == given
    editor.table.selectRow(1)
    editor.remove()
    del given["b"]
    assert editor.columns() == given
    editor.add()  # a row that is empty says nothing
    assert editor.columns() == given
    editor.add("", "count(*)")
    with pytest.raises(ApplicationError, match="Give each column a name"):
        editor.columns()
