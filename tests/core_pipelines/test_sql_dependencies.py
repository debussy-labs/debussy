"""The tables that ``sql_transformation`` finds in the SQL of its movements."""

import pytest

from debussy.core.contracts.table import TimePartitioning
from debussy.pipeline.data_transformation.dependencies import (
    movement_dependencies,
    names_without_schema,
    table_key,
    table_references,
    tables_without_schema,
)
from debussy.pipeline.data_transformation.movement_parameters import (
    SqlMovementParameters,
)

CUSTOMERS = ("trusted", "customers")


def movement(name, query="SELECT 1 AS a", table=None, **more):
    return SqlMovementParameters(name, query, table or f"trusted.{name}", **more)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM trusted.customers",
        "SELECT * FROM Trusted . CUSTOMERS c",
        'SELECT * FROM "trusted"."customers"',
        "SELECT * FROM `trusted.customers`",
        "SELECT * FROM `trusted`.customers",
        "SELECT * FROM raw.orders, trusted.customers",
        "SELECT 'it''s', '--' FROM trusted.customers",
        "SELECT '\\' AS a FROM trusted.customers WHERE b = '\\'",
        r"SELECT 'it\'s' FROM trusted.customers WHERE a = 'it\'s'",
        "SELECT 1 -- don't\nFROM trusted.customers",
        "SELECT 1 # don't\nFROM trusted.customers",
        "SELECT col# FROM trusted.customers",
        "SELECT #1 FROM trusted.customers",
        "SELECT \"it's\" FROM trusted.customers -- it's",
        "SELECT a /* it's */ FROM trusted.customers",
    ],
)
def test_a_table_is_found(sql):
    assert CUSTOMERS in table_references(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 'trusted.customers' AS a FROM raw.t",
        "SELECT 'it''s trusted.customers' AS a FROM raw.t",
        "SELECT 1 -- trusted.customers",
        "SELECT 1 # trusted.customers",
        "SELECT /* FROM trusted.customers\n */ 1",
        "SELECT 1 /* FROM trusted.customers",
        "SELECT * FROM trusted.customers_old",
        "SELECT * FROM untrusted.customers",
        "SELECT customers FROM trusted",
    ],
)
def test_what_is_not_the_table_is_not_found(sql):
    assert CUSTOMERS not in table_references(sql)


def test_a_catalog_may_have_hyphens():
    found = table_references("SELECT * FROM my-project.trusted.customers")
    assert found == {("my-project", "trusted", "customers")}


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT * FROM customers", {"customers"}),
        ('SELECT * FROM raw.o JOIN "Customers" c ON true', {"customers"}),
        ("SELECT * FROM trusted.customers", set()),
        ("SELECT * FROM `trusted.customers`", set()),
        ("SELECT * FROM generate_series(1, 2)", set()),
        ("WITH customers AS (SELECT 1) SELECT * FROM customers", set()),
        ("WITH customers (a) AS(SELECT 1) SELECT * FROM customers", set()),
        (
            "WITH x AS (SELECT 1), customers AS NOT MATERIALIZED (SELECT 2) "
            "SELECT * FROM customers",
            set(),
        ),
        ("SELECT 'FROM customers'", set()),
    ],
)
def test_names_without_schema(sql, expected):
    assert names_without_schema(sql) == expected


def test_table_key():
    assert table_key("Trusted.Customers", "Shop") == ("shop", "trusted", "customers")
    assert table_key("my-db.trusted.customers", "shop")[0] == "my-db"
    for table in ("customers", "a.b.c.d", "trusted.{{ ds }}", None):
        with pytest.raises(ValueError, match="must be <schema>.<table>"):
            table_key(table, "shop")


def test_movements_run_after_the_tables_they_read():
    found = movement_dependencies(
        [
            movement("report", "SELECT * FROM trusted.orders, shop.trusted.customers"),
            movement("orders", "SELECT * FROM raw.orders JOIN trusted.customers"),
            movement("customers", "SELECT * FROM raw.customers"),
            movement("stock", "SELECT * FROM other.trusted.customers"),
            movement("audit", depends_on=["stock"]),
        ],
        "shop",
    )
    assert found == {
        "customers": [],
        "stock": [],
        "orders": ["customers"],
        "audit": ["stock"],
        "report": ["orders", "customers"],
    }
    names = list(found)
    for name, upstream in found.items():
        assert all(names.index(other) < names.index(name) for other in upstream)


@pytest.mark.parametrize(
    ("movements", "message"),
    [
        (
            [movement("a", "SELECT * FROM trusted.b"), movement("b", depends_on=["a"])],
            "in a cycle.*(a -> b -> a|b -> a -> b)",
        ),
        ([movement("a", "SELECT * FROM trusted.a")], "a depends on itself"),
        ([movement("a", depends_on=["x", "y"])], "no movement of the pipeline: x, y"),
        ([movement("a"), movement("a", table="t.b")], "Two movements are named a"),
        (
            [movement("a", table="t.x"), movement("b", table="shop.T.x")],
            "Movements a and b write the same table, shop.T.x",
        ),
        ([movement("a", table="x")], "Movement a: destination_table must be"),
    ],
)
def test_what_has_no_order_is_refused(movements, message):
    with pytest.raises(ValueError, match=message):
        movement_dependencies(movements, "shop")


def test_tables_without_schema():
    movements = [
        movement("customers"),
        movement("report", "SELECT * FROM customers JOIN regions USING (id)"),
    ]
    assert tables_without_schema(movements, "shop") == [("report", "trusted.customers")]


@pytest.mark.parametrize(
    ("values", "message"),
    [
        ({"name": None}, "needs a name"),
        ({"name": "a.b"}, "needs a name of letters"),
        ({"query": " "}, "Movement a: the query is empty"),
        ({"depends_on": "b"}, "depends_on must be a list"),
        ({"partitioning": TimePartitioning(type="DAY")}, "needs a field"),
    ],
)
def test_a_movement_is_checked(values, message):
    with pytest.raises(ValueError, match=message):
        SqlMovementParameters(
            **{"name": "a", "query": "SELECT 1", "destination_table": "t.a", **values}
        )
