"""The diagram of a model, and of a source."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from debussy.application.browser import Database
from debussy.application.modeling import diagram
from debussy.application.modeling.diagram import (
    Column,
    Diagram,
    DiagramTable,
    Relation,
    Role,
    pipeline_diagram,
    source_diagram,
)
from debussy.connections import variable_name
from debussy.core.contracts.table import Table
from debussy.core.contracts.types import NativeColumn
from debussy.engine.source import Source, SourceError
from debussy.interface.gui.drawing.layout import GAP_GROUP, place
from debussy.pipeline.data_transformation.modeling.config import (
    ConfigDataVault,
    ConfigDimensionalModel,
)

EXAMPLES = Path(__file__).parents[1] / "examples"
VAULT = EXAMPLES / "sakila_company/data_transformation/sakila_data_vault"
STAR = EXAMPLES / "sakila_company/data_transformation/sakila_star_schema"
RETAIL = EXAMPLES / "data_transformation/retail_star_schema"


def tables_of(folder):
    return pipeline_diagram(folder / "composition.yaml")


def _written(connection, config, folder, environment):
    """The columns of each table that the SQL of the model gives, on no rows."""
    pipeline = config.load_from_file(folder / "composition.yaml", environment)
    found = {}
    for movement in pipeline.movements_parameters:
        connection.execute(
            f"CREATE TABLE {movement.destination_table} AS {movement.query}"
        )
        rows = connection.execute(f"SELECT * FROM {movement.destination_table}")
        found[movement.name] = {column[0] for column in rows.description}
    return found


def test_the_columns_are_the_ones_that_the_sql_writes():
    duckdb = pytest.importorskip("duckdb")
    environment = EXAMPLES / "environment.yaml"
    with closing(duckdb.connect()) as connection:
        for schema in ("raw", "trusted", "refined"):
            connection.execute(f"CREATE SCHEMA debussy_{schema}")
        for prefix, source in (
            ("mysql_sakila", "store"),
            ("postgresql_sakila", "catalog"),
            ("mssql_sakila", "crm"),
        ):
            folder = (
                EXAMPLES / f"sakila_company/data_ingestion/sakila_{source}_ingestion"
            )
            for path in (folder / "table_schemas").glob("*.yaml"):
                assert path.stem.startswith(prefix)
                fields = Table.load_from_file(str(path)).schema.fields
                columns = ", ".join(f'"{item.name}" {item.type}' for item in fields)
                connection.execute(f"CREATE TABLE debussy_raw.{path.stem} ({columns})")
        for config, folder in (
            (ConfigDataVault, VAULT),
            (ConfigDimensionalModel, STAR),
        ):
            drawn = {
                table.name: {column.name for column in table.columns}
                for table in tables_of(folder).tables
            }
            assert drawn == _written(connection, config, folder, environment)


def test_the_lines_of_a_vault():
    found = tables_of(VAULT)
    roles = {table.name: table.role for table in found.tables}
    assert roles["hub_film"] is Role.HUB
    assert roles["link_rental"] is Role.LINK
    assert roles["sat_address"] is Role.SATELLITE
    assert roles["ref_city"] is Role.REFERENCE
    assert {(r.column, r.end) for r in found.relations if r.start == "sat_address"} == {
        ("address_id", "hub_address"),
        ("city_id", "ref_city"),
    }
    assert Relation("link_rental", "customer_id", "hub_customer") in found.relations
    assert Relation("ref_city", "country_id", "ref_country") in found.relations


def test_a_satellite_of_a_link_has_a_line_to_it(tmp_path):
    path = tmp_path / "composition.yaml"
    path.write_text(
        """\
composition_type: data_vault
name: shop
pipeline: {id: shop, start_date: {year: 2026, month: 1, day: 1}}
sources:
  lines: {keys: {order: order_id, product: product_id}}
links:
  line: {from: lines, keys: [order, product]}
satellites:
  line: {from: lines, link: line, columns: [quantity]}
""",
        encoding="utf-8",
    )
    found = pipeline_diagram(path, str(EXAMPLES / "environment.yaml"))
    assert Relation("sat_line", "order_id", "link_line") in found.relations
    sizes = {table.name: (100.0, 50.0) for table in found.tables}
    places = place(found, sizes)
    lefts = [places[name][0] for name in ("sat_line", "link_line", "hub_order")]
    assert lefts == sorted(set(lefts))


def test_the_lines_of_a_star():
    found = tables_of(RETAIL)
    fact = next(table for table in found.tables if table.role is Role.FACT)
    assert [column.name for column in fact.columns if column.is_key] == [
        "order_item_id"
    ]
    assert {relation.end for relation in found.relations} == {
        table.name for table in found.tables if table.role is Role.DIMENSION
    }


def test_another_type_of_pipeline_has_no_model():
    assert tables_of(EXAMPLES / "data_ingestion/sqlite_sakila_ingestion") is None


@pytest.fixture
def shop(tmp_path, monkeypatch):
    with closing(sqlite3.connect(tmp_path / "shop.db")) as connection:
        connection.executescript(
            """
            CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR(20));
            CREATE TABLE "my orders" (
              id INTEGER PRIMARY KEY,
              customer INTEGER REFERENCES customers (id),
              total DECIMAL(10, 2)
            );
            CREATE TABLE notes (text TEXT);
            """
        )
    settings = {"type": "sqlite", "path": str(tmp_path / "shop.db")}
    monkeypatch.setenv(variable_name("shop"), json.dumps(settings))


def test_a_source(shop, monkeypatch):
    found = source_diagram(Database("shop"))
    assert found.relations == (Relation("my orders", "customer", "customers"),)
    orders = next(table for table in found.tables if table.name == "my orders")
    assert orders.columns == (
        Column("id", "integer", is_key=True),
        Column("customer", "integer"),
        Column("total", "decimal(10, 2)"),
    )
    assert source_diagram(Database("shop", "main")).relations == found.relations
    some = source_diagram(Database("shop"), "ORDERS")
    assert ([table.name for table in some.tables], some.relations) == (
        ["my orders"],
        (),
    )
    monkeypatch.setattr(diagram, "MOST_TABLES", 1)
    assert source_diagram(Database("shop")).left_out == 2


def test_a_table_that_cannot_be_read_keeps_its_name(shop, monkeypatch):
    def refuse(source, table):
        raise SourceError("no permission")

    monkeypatch.setattr(Source, "describe_table", refuse)
    assert source_diagram(Database("shop"), "notes").tables == (
        DiagramTable("notes", Role.TABLE, ()),
    )


@pytest.mark.parametrize(
    ("column", "expected"),
    [
        (NativeColumn("a", "VARCHAR", length=20), "varchar(20)"),
        (NativeColumn("a", "INT", precision=10, scale=0), "int"),
        (NativeColumn("a", "text", length=-1), "text"),
        (NativeColumn("a", "datetime2", precision=27, scale=7), "datetime2"),
    ],
)
def test_the_type_of_a_column(column, expected):
    assert diagram._type(column) == expected


def _diagram(names, relations):
    tables = tuple(DiagramTable(name, Role.TABLE, ()) for name in names)
    return Diagram(tables, tuple(Relation(a, "x", b) for a, b in relations))


def test_the_tables_do_not_cover_each_other():
    """Also with a cycle, a table that names itself, and many that name no other."""
    names = [*"abcde", *(f"alone{n}" for n in range(30))]
    found = _diagram(
        names, [("a", "b"), ("b", "c"), ("c", "a"), ("d", "d"), ("e", "b")]
    )
    sizes = {name: (150.0, 40.0 + 10 * at) for at, name in enumerate(names)}
    places = place(found, sizes)
    assert set(places) == set(names)
    boxes = [(x, y, x + sizes[n][0], y + sizes[n][1]) for n, (x, y) in places.items()]
    for at, one in enumerate(boxes):
        for other in boxes[at + 1 :]:
            apart = one[2] <= other[0] or other[2] <= one[0]
            assert apart or one[3] <= other[1] or other[3] <= one[1]
    assert places["e"][0] < places["b"][0]
    assert place(Diagram(()), {}) == {}


def test_a_star_goes_beside_the_vault():
    """In the diagram of a warehouse, which has the tables of both."""
    roles = {
        "hub_a": Role.HUB,
        "sat_a": Role.SATELLITE,
        "dim_a": Role.DIMENSION,
        "dim_b": Role.DIMENSION,
        "fact_c": Role.FACT,
    }
    tables = tuple(DiagramTable(name, role, ()) for name, role in roles.items())
    pairs = [("sat_a", "hub_a"), ("fact_c", "dim_a"), ("fact_c", "dim_b")]
    relations = tuple(Relation(start, "x", end) for start, end in pairs)
    places = place(Diagram(tables, relations), dict.fromkeys(roles, (100.0, 50.0)))
    in_order = sorted(roles, key=lambda name: places[name][0])
    assert in_order == ["hub_a", "sat_a", "dim_a", "fact_c", "dim_b"]


def test_the_groups_go_from_left_to_right():
    """A line between two of them moves no table to another one."""
    names = {"a1": "a", "a2": "a", "b1": "b", "a3": "a", "b2": "b"}
    tables = tuple(DiagramTable(n, Role.TABLE, (), g) for n, g in names.items())
    relations = (Relation("b1", "x", "b2"), Relation("b1", "x", "a1"))
    places = place(Diagram(tables, relations), dict.fromkeys(names, (100.0, 50.0)))
    ends = [x + 100 for name, (x, _) in places.items() if names[name] == "a"]
    assert places["b1"][0] == max(ends) + GAP_GROUP
    assert places["b2"][0] > places["b1"][0]
    assert len(set(places.values())) == len(names)
