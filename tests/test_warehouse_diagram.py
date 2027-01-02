"""The diagram of the warehouse, with the lines of the models of the project."""

import pytest

pytest.importorskip("duckdb")

from debussy.application.modeling import warehouse
from debussy.application.modeling.diagram import Column, Diagram, Relation, Role
from debussy.application.modeling.warehouse import warehouse_diagram
from debussy.core import local
from debussy.core.config.environment import scaffold
from debussy.provider.cloud import nocloud

HEADER = "pipeline: {id: p, start_date: {year: 2026, month: 1, day: 1}}\n"
VAULT = f"""\
composition_type: data_vault
name: shop
{HEADER}prefix: shop_
sources: {{crm: {{keys: {{customer: id}}}}}}
satellites: {{customer: {{from: crm, key: customer, columns: [name]}}}}
"""
STAR = f"""\
composition_type: dimensional_model
name: shop
{HEADER}sources: {{crm: {{table: crm, key: id}}, sales: {{table: sales, key: id,
  references: {{client: crm}}}}}}
dimensions: {{customer: {{from: crm, columns: [crm.name]}}}}
facts: {{sale: {{from: sales, dimensions: [customer], columns: [sales.total]}}}}
"""
TABLES = """
CREATE SCHEMA debussy_raw; CREATE SCHEMA debussy_trusted; CREATE SCHEMA debussy_refined;
CREATE TABLE debussy_raw."My crm" (id INTEGER);
CREATE TABLE debussy_raw.dim_customer (old TEXT);
CREATE TABLE debussy_trusted.shop_hub_customer (customer_id INTEGER);
CREATE TABLE debussy_trusted.shop_sat_customer (CUSTOMER_ID INTEGER, name TEXT);
CREATE TABLE debussy_refined.dim_customer (customer_id INTEGER, is_inferred BOOLEAN);
CREATE TABLE debussy_refined.fact_sale (customer_id INTEGER, total DECIMAL(10, 2));
"""


@pytest.fixture
def project(tmp_path, monkeypatch):
    """A project whose models wrote the warehouse, and a pipeline that is broken."""
    from debussy.provider.cloud.nocloud.duckdb.connection import connect

    for name in (local.LOCAL_HOME_VARIABLE, local.ENVIRONMENT_FILE_VARIABLE):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, str(tmp_path / "dw.duckdb"))
    answers = scaffold.ask_all(
        lambda question, default: default, {"platform": "none", "name": "dev"}
    )
    text = scaffold.render_environment(scaffold.build_environment(answers))
    (tmp_path / "environment.yaml").write_text(text, encoding="utf-8")
    broken = f"composition_type: data_vault\nname: b\n{HEADER}sources: nope\n"
    for name, text in (("vault", VAULT), ("star", STAR), ("broken", broken)):
        path = tmp_path / f"pipelines/{name}/composition.yaml"
        path.parent.mkdir(parents=True)
        path.write_text(text, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    with connect() as connection:
        connection.execute(TABLES)
    return tmp_path


def test_the_warehouse_has_the_lines_of_the_models(project):
    found = warehouse_diagram()
    tables = {table.name: table for table in found.tables}
    assert {name: table.role for name, table in tables.items()} == {
        "My crm": Role.TABLE,
        "debussy_raw.dim_customer": Role.TABLE,
        "debussy_refined.dim_customer": Role.DIMENSION,
        "fact_sale": Role.FACT,
        "shop_hub_customer": Role.HUB,
        "shop_sat_customer": Role.SATELLITE,
    }
    assert tables["shop_sat_customer"].dataset == "debussy_trusted"
    assert tables["shop_sat_customer"].columns == (
        Column("CUSTOMER_ID", "integer", is_key=True),
        Column("name", "varchar"),
    )
    assert tables["fact_sale"].columns[1] == Column("total", "decimal(10,2)")
    assert set(found.relations) == {
        Relation("shop_sat_customer", "customer_id", "shop_hub_customer"),
        Relation("fact_sale", "customer_id", "debussy_refined.dim_customer"),
    }


def test_some_tables_of_the_warehouse(project, monkeypatch):
    found = warehouse_diagram("FACT")
    assert [table.name for table in found.tables] == ["fact_sale"]
    assert found.relations == ()
    monkeypatch.setattr(warehouse, "MOST_TABLES", 2)
    assert warehouse_diagram().left_out == 4


def test_a_warehouse_with_no_data(project):
    (project / "dw.duckdb").unlink()
    assert warehouse_diagram() == Diagram(())


@pytest.mark.parametrize(
    ("name", "place"),
    [
        ("`my-project.raw.orders`", ("raw", "orders")),
        ('"ana"."My.orders"', ("ana", "My.orders")),
        ("cat.raw.orders", ("raw", "orders")),
        ('"orders"', ("", "orders")),
    ],
)
def test_where_a_table_is(name, place):
    assert warehouse._place(name) == place
