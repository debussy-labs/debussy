"""The ``data_vault`` pipelines: their model, its SQL and its rows on DuckDB."""

import io
import os
from pathlib import Path
from unittest import mock

import pytest
import yaml

from debussy.core.config.loading import load_yaml_pipeline
from debussy.interface.cli import main
from debussy.pipeline.data_transformation.modeling import config as configs

REPO_ROOT = Path(__file__).resolve().parents[2]
ENVIRONMENT_FILE = REPO_ROOT / "examples/environment.yaml"
MODEL = {
    "updated_at": "changed_at",
    "sources": {
        "crm_customer": {"keys": {"customer": "id", "city": "city_id"}},
        "shop_order": {
            "keys": {"order": "order_id", "customer": "client"},
            "updated_at": None,
        },
    },
    "links": {
        "customer_city": {
            "from": "crm_customer",
            "keys": ["customer", "city"],
            "driving": ["customer"],
        },
        "order_customer": {"from": "shop_order", "keys": ["order", "customer"]},
    },
    "satellites": {
        "customer": {"from": "crm_customer", "key": "customer", "columns": ["email"]},
        "order_customer": {
            "from": "shop_order",
            "link": "order_customer",
            "columns": {"total": "amount"},
        },
    },
    "reference_tables": {
        "city": {"from": "crm_customer", "key": "city_id", "columns": ["email"]}
    },
}
CUSTOMER = "id INT, city_id INT, email VARCHAR, changed_at TIMESTAMP"
ORDER = "order_id INT, client INT, amount INT"


@pytest.fixture(autouse=True)
def restore_environment():
    """A run sets the warehouse and the variables of its environment file."""
    with mock.patch.dict(os.environ):
        yield


@pytest.fixture
def write(tmp_path):
    def _write(model=MODEL, **more) -> Path:
        content = {
            "composition_type": "data_vault",
            "name": "vault",
            "pipeline": {"id": "vault", "start_date": "2026-01-01"},
            **model,
            **more,
        }
        path = tmp_path / "composition.yaml"
        path.write_text(yaml.safe_dump(content, sort_keys=False))
        return path

    return _write


@pytest.fixture
def load(write):
    return lambda *args, **more: load_yaml_pipeline(
        write(*args, **more), ENVIRONMENT_FILE
    )[0]


@pytest.fixture
def rows(write, tmp_path, monkeypatch):
    """Runs the vault over raw rows, and gives a function that queries it."""
    duckdb = pytest.importorskip("duckdb")
    monkeypatch.setenv("DEBUSSY__LOCAL__HOME", str(tmp_path / "home"))
    warehouse = tmp_path / "warehouse.duckdb"

    def _rows(customers=(), orders=(), **more):
        with duckdb.connect(str(warehouse)) as connection:
            connection.execute("CREATE SCHEMA debussy_raw")
            for name, columns, values in (
                ("crm_customer", CUSTOMER, customers),
                ("shop_order", ORDER, orders),
            ):
                table = f"debussy_raw.{name}"
                connection.execute(
                    f"CREATE TABLE {table} ({columns}, _ts_ingestion TIMESTAMP)"
                )
                for row in values:
                    marks = ", ".join("?" * len(row))
                    connection.execute(f"INSERT INTO {table} VALUES ({marks})", row)
        out = io.StringIO()
        command = ["run", str(write(**more)), "--env", str(ENVIRONMENT_FILE)]
        assert main([*command, "--warehouse", str(warehouse)], out=out) == 0, (
            out.getvalue()
        )

        def query(sql: str) -> list:
            with duckdb.connect(str(warehouse)) as connection:
                return connection.execute(sql).fetchall()

        return query

    return _rows


def _day(day: int) -> str:
    return f"2026-01-0{day}"


def test_every_table_of_the_model_is_a_movement(load):
    config = load(prefix="shop_")
    tables = {
        movement.name: movement.destination_table
        for movement in config.movements_parameters
    }
    assert list(tables) == [
        "hub_customer",
        "hub_city",
        "hub_order",
        "link_customer_city",
        "link_order_customer",
        "sat_customer",
        "sat_order_customer",
        "ref_city",
    ]
    assert tables["hub_city"] == "debussy_trusted.shop_hub_city"
    assert not any(config.dependencies().values())


def test_the_dataset_of_the_vault_may_be_another(load):
    movement = load(dataset="vault").movements_parameters[0]
    assert movement.destination_table == "vault.hub_customer"


def test_a_hub_has_the_keys_of_every_source(rows):
    query = rows(
        [(1, 7, "a", _day(1), _day(3)), (None, 7, "a", _day(1), _day(3))],
        [(10, 1, 5, _day(2)), (11, 2, 5, _day(4))],
    )
    assert query(
        "SELECT customer_id, load_date::DATE::VARCHAR, record_source "
        "FROM debussy_trusted.hub_customer ORDER BY 1"
    ) == [(1, _day(2), "shop_order"), (2, _day(4), "shop_order")]


def test_a_satellite_has_a_row_for_each_change(rows):
    """A value that goes back is a version; one loaded again as it was is not."""
    emails = ["a", "a", "b", None, None, "a"]
    query = rows([(1, 7, email, None, _day(n)) for n, email in enumerate(emails, 1)])
    assert query(
        "SELECT email, load_date::DATE::VARCHAR, version_number "
        "FROM debussy_trusted.sat_customer ORDER BY version_number"
    ) == [("a", _day(1), 1), ("b", _day(3), 2), (None, _day(4), 3), ("a", _day(6), 4)]


def test_the_time_of_the_source_orders_the_versions(rows):
    """An old day that is loaded again is not the newest, nor is a row with no time."""
    query = rows(
        [
            (1, 7, "new", _day(2), _day(2)),
            (1, 7, "old", _day(1), _day(5)),
            (1, 7, "first", None, _day(6)),
        ]
    )
    assert query(
        "SELECT email FROM debussy_trusted.sat_customer ORDER BY version_number"
    ) == [("first",), ("old",), ("new",)]


def test_a_version_with_only_nulls_is_kept(rows):
    query = rows([(1, 7, None, None, _day(1))])
    assert query("SELECT email, version_number FROM debussy_trusted.sat_customer") == [
        (None, 1)
    ]


def test_a_link_marks_what_its_driving_key_has_now(rows):
    query = rows(
        [
            (1, 5, "a", None, _day(1)),
            (1, 6, "a", None, _day(2)),
            (1, 5, "a", None, _day(3)),
            (2, 5, "a", None, _day(1)),
            (2, None, "a", None, _day(2)),
        ]
    )
    assert query(
        "SELECT customer_id, city_id, load_date::DATE::VARCHAR, is_current "
        "FROM debussy_trusted.link_customer_city ORDER BY 1, 2"
    ) == [(1, 5, _day(1), True), (1, 6, _day(2), False), (2, 5, _day(1), False)]


def test_a_satellite_may_describe_a_link(rows):
    query = rows(orders=[(10, 1, 5, _day(1)), (10, 1, 8, _day(2)), (10, 2, 8, _day(3))])
    assert query(
        "SELECT order_id, customer_id, total, version_number "
        "FROM debussy_trusted.sat_order_customer ORDER BY 2, 4"
    ) == [(10, 1, 5, 1), (10, 1, 8, 2), (10, 2, 8, 1)]
    link = "SELECT customer_id FROM debussy_trusted.link_order_customer ORDER BY 1"
    assert query(link) == [(1,), (2,)]


def test_a_reference_table_has_the_last_values(rows):
    query = rows([(1, 7, "a", _day(1), _day(1)), (1, 7, "b", _day(2), _day(2))])
    assert query("SELECT city_id, email FROM debussy_trusted.ref_city") == [(7, "b")]


def test_names_are_quoted_as_the_warehouse_does(load, monkeypatch):
    model = {"sources": {"crm-o'rder": {"keys": {"order": "the order"}}}}
    monkeypatch.setattr(configs, "configured_warehouse", lambda: "bigquery")
    query = load(model).movements_parameters[0].query
    assert "`the order` AS `order_id`" in query
    assert "FROM debussy_raw.`crm-o'rder`" in query
    assert "'crm-o''rder' AS record_source" in query
    monkeypatch.setattr(configs, "configured_warehouse", lambda: None)
    assert '"the order" AS "order_id"' in load(model).movements_parameters[0].query


def test_a_warehouse_has_to_declare_its_quote(load, monkeypatch):
    monkeypatch.setattr(configs, "configured_warehouse", lambda: "other")
    with pytest.raises(ValueError, match="The warehouse other does not declare"):
        load()


@pytest.fixture
def definitions(tmp_path):
    folder = tmp_path / "tables"
    folder.mkdir()
    columns = {
        "crm_customer": ["id", "city_id", "EMAIL", "changed_at", "_hash_key"],
        "shop_order": ["order_id", "client", "amount", "_ts_window_start"],
    }
    for name, names in columns.items():
        fields = [{"name": column, "data_type": "VARCHAR"} for column in names]
        content = {"type_system": "iso", "fields": fields}
        short = tmp_path / "short" / f"{name.partition('_')[2]}.yaml"
        short.parent.mkdir(exist_ok=True)
        for file in (folder / f"{name}.yaml", short):
            file.write_text(yaml.safe_dump(content))
    return folder


def test_the_columns_are_checked_with_the_table_definitions(load, definitions):
    queries = {
        movement.name: movement.query
        for movement in load(table_definitions="tables").movements_parameters
    }
    assert "_ts_ingestion, _hash_key" in queries["sat_customer"]
    assert "ORDER BY _ts_ingestion, _ts_window_start" in queries["sat_order_customer"]
    load(table_definitions={"crm": "short", "shop": "short"})
    satellites = {
        "customer": {"from": "crm_customer", "key": "customer", "columns": ["mail"]}
    }
    with pytest.raises(ValueError, match="crm_customer has no column mail"):
        load(table_definitions=["tables"], satellites=satellites)
    (definitions / "shop_order.yaml").unlink()
    with pytest.raises(ValueError, match="there is no definition of shop_order in"):
        load(table_definitions=["tables"])


def _with(section: str, name: str, **values) -> dict:
    return {section: {**MODEL[section], name: values}}


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"sources": None}, "links.customer_city.from: 'crm_customer' is not one of -"),
        ({"links": None, "sources": {"a": None}, "satellites": None,
          "reference_tables": None}, "sources: at least one table needs keys"),
        ({"sources": ["a"]}, "sources must be a mapping of names"),
        (
            _with("reference_tables", "customer", **{"from": "shop_order"}, key="client",
                  columns=["amount"]),
            "reference_tables.customer: a satellite has this name",
        ),
        (
            _with("satellites", "a", **{"from": "shop_order"}, key="order",
                  columns=["amount"], references={"amount": "b"}),
            "satellites.a.references.amount: 'b' is not one of city",
        ),
        (
            _with("satellites", "a", **{"from": "shop_order"}, key="order",
                  columns=["amount"], references={"b": "city"}),
            "satellites.a.references: 'b' is not one of amount",
        ),
        ({"sources": {" ": None}}, "sources must be a name"),
        ({"prefix": 1}, "prefix must be a name, not 1"),
        (_with("sources", "a", keys={1: "b"}), "sources.a.keys: 1 must have only"),
        (
            _with("satellites", "a", **{"from": "shop_order"}, key="order", columns=[1]),
            "a list of names",
        ),
        ({"movements": []}, "this pipeline type has no movements"),
        ({"satelites": {}}, "unknown keys satelites"),
        (_with("sources", "a", key="b"), "sources.a: unknown keys key"),
        (_with("sources", "a", keys={"Order": "b"}), "'Order' must have only lower"),
        (_with("sources", "a", keys={"order": 1}), "sources.a.keys.order must be a name"),
        ({"sources": {"a": "b"}}, "sources.a must be a mapping"),
        (_with("links", "a", keys=["b", "c"]), "links.a: from is required"),
        (_with("links", "a", **{"from": "shop_order"}, keys="order"), "a list of names"),
        (
            _with("links", "a", **{"from": "shop_order"}, keys=["order", "city"]),
            "'city' is not one of order, customer",
        ),
        (
            _with("links", "a", **{"from": "shop_order"}, keys=["order"]),
            "a link has two keys or more",
        ),
        (
            _with("links", "a", **{"from": "shop_order"}, keys=["order", "order"]),
            "has order more than once",
        ),
        (
            _with("links", "a", **{"from": "shop_order"}, keys=["order", "customer"],
                  driving=["order", "customer"]),
            "driving has every key",
        ),
        (
            _with("satellites", "a", **{"from": "shop_order"}, columns=["amount"]),
            "satellites.a: give a key or a link",
        ),
        (
            _with("satellites", "a", **{"from": "shop_order"}, key="order",
                  columns=["order_id"]),
            "a column order_id of its own",
        ),
        (
            _with("satellites", "a", **{"from": "shop_order"}, key="order", columns={}),
            "satellites.a: columns is required",
        ),
    ],
)  # fmt: skip
def test_a_mistake_in_the_model_says_where_it_is(load, change, message):
    with pytest.raises(ValueError, match="composition.yaml: .*") as error:
        load(**change)
    assert message in str(error.value)


def test_plan_prints_the_sql(write):
    out = io.StringIO()
    command = ["plan", str(write()), "--env", str(ENVIRONMENT_FILE), "--format", "sql"]
    assert main(command, out=out) == 0
    text = out.getvalue()
    assert text.startswith("-- my-gcp-project.debussy_trusted.hub_customer\nSELECT")
    assert text.count(";\n") == 8
