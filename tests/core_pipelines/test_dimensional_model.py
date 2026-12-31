"""The ``dimensional_model`` pipelines: their model, its SQL and its rows on DuckDB."""

import os
from pathlib import Path
from unittest import mock

import pytest
import yaml

from debussy.core.config.loading import load_yaml_pipeline

REPO_ROOT = Path(__file__).resolve().parents[2]
ENVIRONMENT_FILE = REPO_ROOT / "examples/environment.yaml"
PIPELINE = {"name": "star", "pipeline": {"id": "star", "start_date": "2026-01-01"}}
OVER_TABLES = {
    "composition_type": "dimensional_model",
    "updated_at": "changed_at",
    "sources": {
        "customers": {
            "table": "customer",
            "key": "id",
            "references": {"city_id": "cities"},
        },
        "cities": {
            "table": "debussy_trusted.city",
            "key": "city_id",
            "references": {"mayor_id": "mayors"},
        },
        "mayors": {"table": "debussy_trusted.customer", "key": "id"},
        "orders": {
            "table": "debussy_raw.order",
            "key": "order_id",
            "references": {"client": "customers"},
        },
        "items": {
            "table": "item",
            "key": "item_id",
            "references": {"order_id": "orders"},
        },
    },
    "dimensions": {
        "customer": {
            "from": "customers",
            "columns": {
                "email": "customers.email",
                "city": ["customers.city_name", "cities.name"],
            },
        }
    },
    "facts": {
        "sales": {
            "from": "items",
            "dimensions": ["customer"],
            "where": "orders.status <> 'cancelled'",
            "columns": {
                "amount": {"sql": "items.quantity * items.price"},
                "note": {"sql": "UPPER('items.x ' || orders.status)"},
            },
        }
    },
}
VAULT = {
    "composition_type": "data_vault",
    "prefix": "shop_",
    "updated_at": "changed_at",
    "sources": {
        "customer": {"keys": {"customer": "id"}},
        "order": {"keys": {"order": "order_id", "customer": "client"}},
        "item": {"keys": {"item": "item_id", "order": "order_id"}},
        "city": {},
    },
    "links": {
        "item": {"from": "item", "keys": ["item", "order"], "driving": ["item"]},
        "order": {"from": "order", "keys": ["order", "customer"], "driving": ["order"]},
        "free": {"from": "order", "keys": ["order", "customer"]},
    },
    "satellites": {
        "customer": {
            "from": "customer",
            "key": "customer",
            "columns": ["email", "city_id"],
            "references": {"city_id": "city"},
        },
        "order": {"from": "order", "key": "order", "columns": ["status"]},
        "order_of_customer": {
            "from": "order",
            "link": "order",
            "columns": {"last_status": "status"},
        },
        "item": {"from": "item", "key": "item", "columns": ["quantity", "price"]},
    },
    "reference_tables": {
        "city": {"from": "city", "key": "city_id", "columns": ["name"]}
    },
}
OVER_VAULT = {
    "composition_type": "dimensional_model",
    "data_vault": "vault.yaml",
    "dimensions": {
        "customer": {
            "key": "customer",
            "columns": {"email": "customer.email", "city": "city.name"},
        },
        "order": {"key": "order"},
    },
    "facts": {
        "sales": {
            "key": "item",
            "through": ["item", "order"],
            "keys": ["order"],
            "dimensions": ["customer"],
            "where": "order.status <> 'cancelled'",
            "columns": {
                "amount": {"sql": "item.quantity * item.price"},
                "last_status": "order_of_customer.last_status",
            },
        }
    },
}
RAW = {
    "customer": "id INT, email VARCHAR, city_id INT, city_name VARCHAR",
    "order": "order_id INT, client INT, status VARCHAR",
    "item": "item_id INT, order_id INT, quantity INT, price INT",
    "city": "city_id INT, name VARCHAR",
}


@pytest.fixture(autouse=True)
def restore_environment():
    """A load sets the variables of its environment file."""
    with mock.patch.dict(os.environ):
        yield


@pytest.fixture
def load(tmp_path):
    """Loads a model, next to the vault, with some of its keys changed."""

    def _load(model, vault=VAULT, **change):
        (tmp_path / "vault.yaml").write_text(
            yaml.safe_dump({**PIPELINE, **vault}, sort_keys=False)
        )
        path = tmp_path / "composition.yaml"
        path.write_text(
            yaml.safe_dump({**PIPELINE, **model, **change}, sort_keys=False)
        )
        return load_yaml_pipeline(path, ENVIRONMENT_FILE)[0]

    return _load


@pytest.fixture
def warehouse():
    duckdb = pytest.importorskip("duckdb")
    with duckdb.connect() as connection:
        for schema in ("raw", "trusted", "refined"):
            connection.execute(f"CREATE SCHEMA debussy_{schema}")
        for name, columns in RAW.items():
            connection.execute(
                f'CREATE TABLE debussy_raw."{name}" '
                f"({columns}, changed_at DATE, _ts_ingestion TIMESTAMP)"
            )
        connection.execute(
            "CREATE TABLE debussy_trusted.city AS "
            "SELECT 7 AS city_id, 'Tokyo' AS name, 3 AS mayor_id"
        )
        connection.execute(
            "CREATE TABLE debussy_trusted.customer AS SELECT 3 AS id, 'Ana' AS name"
        )
        yield connection


def _insert(warehouse, table, *rows):
    for row in rows:
        marks = ", ".join("?" * len(row))
        warehouse.execute(f'INSERT INTO debussy_raw."{table}" VALUES ({marks})', row)


def _run(warehouse, config):
    for movement in config.movements_parameters:
        warehouse.execute(
            f"CREATE OR REPLACE TABLE {movement.destination_table} AS {movement.query}"
        )


def _query(warehouse, sql):
    return warehouse.execute(sql).fetchall()


@pytest.fixture(params=["tables", "vault"])
def build(request, load, warehouse):
    """Builds the star, over the raw tables or over the vault, that say the same."""

    def _build():
        if request.param == "vault":
            _insert(warehouse, "city", (7, "Tokyo", _day(1), _day(1)))
            star = load(OVER_VAULT)
            _run(warehouse, load(VAULT))
            _run(warehouse, star)
        else:
            _run(warehouse, load(OVER_TABLES))

    return _build


def _day(day: int) -> str:
    return f"2026-01-0{day}"


def test_a_star_has_the_last_values(build, warehouse):
    _insert(
        warehouse,
        "customer",
        (1, "old", 7, None, _day(1), _day(1)),
        (1, "new", 7, None, _day(2), _day(2)),
        (1, "older", 7, None, _day(1), _day(3)),
    )
    _insert(
        warehouse,
        "order",
        (10, 1, "open", _day(1), _day(1)),
        (11, 1, "cancelled", _day(1), _day(1)),
    )
    _insert(
        warehouse,
        "item",
        (100, 10, 1, 5, _day(1), _day(1)),
        (100, 10, 2, 5, _day(2), _day(2)),
        (101, 11, 1, 5, _day(1), _day(1)),
    )
    build()
    assert _query(warehouse, "FROM debussy_refined.dim_customer") == [
        (1, "new", "Tokyo", False)
    ]
    assert _query(
        warehouse, "SELECT item_id, customer_id, amount FROM debussy_refined.fact_sales"
    ) == [(100, 1, 10)]


def test_a_sale_of_a_customer_that_is_late_stays(build, warehouse):
    """The next run, once the source has the customer, fills it in."""
    _insert(warehouse, "order", (10, 1, "open", _day(1), _day(1)))
    _insert(warehouse, "item", (100, 10, 2, 5, _day(1), _day(1)))
    build()
    joined = (
        "SELECT item_id, amount, email, is_inferred FROM debussy_refined.fact_sales "
        "JOIN debussy_refined.dim_customer USING (customer_id)"
    )
    assert _query(warehouse, joined) == [(100, 10, None, True)]
    _insert(warehouse, "customer", (1, "a", 7, None, _day(2), _day(2)))
    build()
    assert _query(warehouse, joined) == [(100, 10, "a", False)]


def test_a_key_that_only_another_table_names_is_not_a_fact(load, warehouse):
    """The item names order 10, which no source describes yet."""
    _insert(warehouse, "item", (100, 10, 2, 5, _day(1), _day(1)))
    facts = {"order": {"key": "order", "columns": ["order.status"]}}
    star = load(OVER_VAULT, facts=facts)
    _run(warehouse, load(VAULT))
    _run(warehouse, star)
    assert _query(warehouse, "FROM debussy_refined.fact_order") == []
    assert _query(warehouse, "FROM debussy_refined.dim_order") == [(10, True)]


def test_a_key_with_no_satellite_describes_itself(load, warehouse):
    satellites = {
        name: item for name, item in VAULT["satellites"].items() if name != "order"
    }
    _insert(warehouse, "order", (10, 1, "open", _day(1), _day(1)))
    facts = {"order": {"key": "order", "through": ["order"], "dimensions": ["order"]}}
    vault = {**VAULT, "satellites": satellites}
    star = load(OVER_VAULT, vault, facts=facts)
    _run(warehouse, load(vault))
    _run(warehouse, star)
    assert _query(warehouse, "FROM debussy_refined.fact_order") == [(10,)]
    assert _query(warehouse, "FROM debussy_refined.dim_order") == [(10, False)]


def test_a_fact_may_be_of_what_a_dimension_is(load, warehouse):
    facts = {"signup": {"from": "customers", "dimensions": ["customer"]}}
    _insert(warehouse, "customer", (1, "a", 7, None, _day(1), _day(1)))
    _run(warehouse, load(OVER_TABLES, facts=facts))
    assert _query(warehouse, "FROM debussy_refined.fact_signup") == [(1, 1)]


def test_names_of_the_tables(load):
    star = load(OVER_VAULT, prefix="shop_", dataset="marts")
    assert [movement.destination_table for movement in star.movements_parameters] == [
        "marts.shop_dim_customer",
        "marts.shop_dim_order",
        "marts.shop_fact_sales",
    ]


def test_the_columns_of_raw_tables_are_checked(load, tmp_path):
    tables = {
        "customer": ["id", "email", "city_id", "city_name", "changed_at"],
        "order": ["order_id", "client", "status", "changed_at"],
        "item": ["item_id", "order_id", "quantity", "price", "changed_at"],
    }
    for name, columns in tables.items():
        fields = [{"name": column, "data_type": "VARCHAR"} for column in columns]
        (tmp_path / f"{name}.yaml").write_text(
            yaml.safe_dump({"type_system": "iso", "fields": fields})
        )
    load(OVER_TABLES, table_definitions=".")
    with pytest.raises(ValueError, match="dimensions.customer: customers has no colum"):
        load(
            OVER_TABLES,
            table_definitions=".",
            dimensions={"customer": {"from": "customers", "columns": ["customers.x"]}},
        )
    with pytest.raises(ValueError, match="sources.orders: order has no column buyer"):
        load(
            OVER_TABLES,
            table_definitions=".",
            **_source("orders", references={"buyer": "customers"}),
        )


def test_what_is_not_a_column_stays_as_it_is(load):
    text = "f.g(items.price) + 1.5 /* a.b */ + {{ ds.x }} + items.`price`"
    facts = {"sales": {"from": "items", "columns": {"x": {"sql": text}}}}
    query = load(OVER_TABLES, facts=facts).movements_parameters[-1].query
    price = '"source_items"."price"'
    expected = f"f.g({price}) + 1.5 /* a.b */ + {{{{ ds.x }}}} + {price} AS"
    assert expected in query.replace("`", '"')


def _source(name: str, **change) -> dict:
    sources = OVER_TABLES["sources"]
    return {"sources": {**sources, name: {**sources[name], **change}}}


def _fact(model: dict, **change) -> dict:
    return {"facts": {"sales": {**model["facts"]["sales"], **change}}}


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"data_vault": "vault.yaml"}, "give a data_vault, or sources"),
        ({"dimensions": None, "facts": None}, "give dimensions, facts or both"),
        ({"dimensions": {"a": {"from": "b"}}, "facts": None},
         "dimensions.a.from: 'b' is not one of customers"),
        ({"dimensions": {"a": {"from": "items", "history": True}}},
         "dimensions.a: history is not supported yet"),
        ({"dimensions": {"a": {"from": "items", "through": ["b"]}}},
         "dimensions.a: unknown keys through"),
        (_source("items", references={"a": "b"}), "sources.items.references.a: 'b'"),
        (_source("mayors", updated_at="a"), "updated_at is for a raw table"),
        (_source("items", references={"a": "orders", "b": "orders"}),
         "orders is reached in more than one way, from items.a and items.b"),
        (_fact(OVER_TABLES, dimensions=["b"]), "facts.sales.dimensions: 'b' is not"),
        (_fact(OVER_TABLES, where=1), "facts.sales.where must be a name"),
        (_fact(OVER_TABLES, columns={"a": "b"}), "facts.sales.columns.a: 'b' must be"),
        (_fact(OVER_TABLES, columns={"a": []}), "facts.sales.columns.a is empty"),
        (_fact(OVER_TABLES, columns={"a": "b.c"}), "facts.sales: 'b' is not one of"),
        (_fact(OVER_TABLES, columns=["orders.a", "items.a"]), "have one name"),
        (_fact(OVER_TABLES, columns={"item_id": "orders.a"}), "two columns item_id"),
        ({"facts": {"a": {"from": "orders", "columns": ["items.price"]}}},
         "facts.a: nothing here has a reference to items"),
    ],
)  # fmt: skip
def test_a_mistake_over_tables_says_where_it_is(load, change, message):
    with pytest.raises(ValueError, match="composition.yaml: .*") as error:
        load(OVER_TABLES, **change)
    assert message in str(error.value)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"updated_at": "a"}, "updated_at is of the data vault"),
        ({"data_vault": "no.yaml"}, "data_vault: there is no file"),
        ({"dimensions": {"a": {"key": "b"}}, "facts": None},
         "dimensions.a.key: 'b' is not one of customer"),
        (_fact(OVER_VAULT, through=["a"]), "facts.sales.through: 'a' is not one of"),
        (_fact(OVER_VAULT, through=["item", "free"]),
         "the link free has no driving key"),
        (_fact(OVER_VAULT, through=["order", "item"]),
         "the link order is followed from order, which is not reached before it"),
        (_fact(OVER_VAULT, through=["item"]),
         "facts.sales, the keys that it reaches: 'customer' is not one of item, order"),
        (_fact(OVER_VAULT, columns={"a": "item.b"}), "facts.sales: item has no column"),
    ],
)  # fmt: skip
def test_a_mistake_over_a_vault_says_where_it_is(load, change, message):
    with pytest.raises(ValueError, match="composition.yaml: .*") as error:
        load(OVER_VAULT, **change)
    assert message in str(error.value)


def test_a_mistake_in_the_vault_names_its_file(load):
    with pytest.raises(ValueError, match=r"composition.yaml: data_vault: .*vault.yaml"):
        load(OVER_VAULT, {**VAULT, "links": {"a": {}}})
