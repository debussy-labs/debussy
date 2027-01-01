"""``debussy new pipeline --type synthetic_to_rdbms``."""

import json
import sqlite3

import pytest
import yaml

from debussy.application.new.generators import guess
from debussy.application.new.synthetic import read_columns, singular
from debussy.core.contracts import types
from debussy.engine.synthetic.columns import read_column
from debussy.engine.synthetic.convert import SUPPORTED
from tests.test_cli_new import composition, folder, project, run  # noqa: F401

NEW = ("new", "pipeline", "data", "--type", "synthetic_to_rdbms")
START = ("--start-date", "2026-01-01")
TARGET = ("--destination-type", "sqlite", "--connection", "shop_write")
CUSTOMERS = ("--movement", "customers", "--columns", "name varchar(100)")


@pytest.fixture
def shop(project, monkeypatch):  # noqa: F811
    settings = {"type": "sqlite", "path": str(project / "made.db")}
    monkeypatch.setenv("DEBUSSY__CONNECTION__SHOP_WRITE", json.dumps(settings))
    return project


def _movements(project) -> dict:  # noqa: F811
    return {m["name"]: m for m in composition(project, "data")["movements"]}


def _columns(movement: dict) -> list[str]:
    return [column["name"] for column in movement["columns"]]


def test_from_the_options_to_the_rows(shop):
    pytest.importorskip("faker")
    code, out = run(
        *(*NEW, *START, *TARGET, "--no-input", *CUSTOMERS),
        *("--movement", "orders", "--references", "customers", "--rows", "50"),
        *("--columns", "total decimal(10,2), status varchar(9)", "--per-day", "20"),
    )
    assert code == 0
    assert "Review the generators with a TODO: 1." in out
    assert "is not set" not in out
    orders = _movements(shop)["orders"]
    assert orders["volume"]["per_day"] == {"poisson": {"lam": 20}}
    assert _columns(orders) == [
        *("order_id", "customer_id", "total", "status", "created_at", "updated_at")
    ]
    file = str(shop / "pipelines/data/composition.yaml")
    assert run("validate", file)[0] == 0
    day = ("--logical-date", "2026-01-01", "--data-interval-end", "2026-01-02")
    assert run("run", file, "-q", *day)[0] == 0
    made = sqlite3.connect(shop / "made.db")
    assert made.execute("SELECT count(*) FROM customers").fetchone() == (1000,)
    assert made.execute("SELECT count(*) FROM orders").fetchone()[0] > 50
    made.close()


def test_from_the_answers(shop, monkeypatch):
    monkeypatch.delenv("DEBUSSY__CONNECTION__SHOP_WRITE")
    code, out = run(
        *(*NEW, *START),
        answers=[
            *("postgres", "shop_write"),
            *("customers", "name", "name varchar(100)", "many", "", "10"),
            *("orders", "total decimal(8,2)", "customers", "", "5", "0.5"),
            *("items", "quantity int", "orders", "5-1", "1-3"),
            "",
        ],
    )
    assert code == 0
    assert "The connection shop_write is not set" in out
    found = composition(shop, "data")
    assert found["target"]["type"] == "postgresql"
    customers, orders, items = _movements(shop).values()
    assert items["volume"] == {
        "per_parent": {"movement": "orders", "values": [1, 2, 3]}
    }
    assert customers["volume"] == {
        "initial": 1000,
        "history": "365d",
        "per_day": {"poisson": {"lam": 10}},
    }
    assert orders["volume"]["per_day"] == {"poisson": {"lam": 0.5}}
    assert orders["foreign_keys"][0]["references"]["movement"] == "customers"


def test_the_options_leave_only_the_rest_to_ask(shop):
    argv = (*NEW, *START, *TARGET, "--movement", "customers")
    assert run(*argv, answers=["name varchar(100)"])[0] == 0
    defaults = ("--rows", "5", "--per-day", "0", "--columns", "note varchar(50)")
    argv = (*NEW, *START, *TARGET, *defaults, "--force")
    assert run(*argv, answers=["a", "b", "a", ""])[0] == 0
    assert _columns(_movements(shop)["b"])[:2] == ["b_id", "a_id"]


def test_the_rows_for_each_parent(shop):
    pytest.importorskip("faker")
    code, _ = run(
        *(*NEW, *START, *TARGET, "--no-input", "--rows", "40", *CUSTOMERS),
        *("--movement", "orders", "--references", "customers", "--per-day", "9"),
        *("--columns", "status varchar(9)"),
        *("--movement", "items", "--references", "orders,customers"),
        *("--per-parent", "2-4", "--columns", "quantity int"),
    )
    assert code == 0
    file = str(shop / "pipelines/data/composition.yaml")
    day = ("--logical-date", "2026-01-01", "--data-interval-end", "2026-01-02")
    assert run("run", file, "-q", *day)[0] == 0
    made = sqlite3.connect(shop / "made.db")
    query = "SELECT count(*) FROM items GROUP BY order_id"
    counts = [count for (count,) in made.execute(query)]
    assert set(counts) == {2, 3, 4}
    assert made.execute("SELECT count(*) FROM orders").fetchone() == (len(counts),)
    made.close()


def test_a_movement_chooses_its_own_kind_of_volume(shop):
    code, _ = run(
        *(*NEW, *START, *TARGET, "--no-input", "--columns", "x int"),
        *("--per-parent", "2", "--movement", "a", "--rows", "9"),
        *("--movement", "b", "--references", "a"),
    )
    assert code == 0
    assert [movement["volume"] for movement in _movements(shop).values()] == [
        {"initial": 9, "history": "365d"},
        {"per_parent": {"movement": "a", "values": [2]}},
    ]


def test_the_keys(shop):
    code, _ = run(
        *(*NEW, *START, *TARGET, "--no-input", "--movement", "countries"),
        *("--key", "code", "--columns", "code varchar(10), name varchar(50)"),
        *("--movement", "staff", "--references", "staff,countries"),
        *("--columns", "code varchar(10), deleted_at timestamp"),
        *("--movement", "offices", "--columns", "updated_at timestamp(3), code int"),
    )
    assert code == 0
    countries, staff, offices = _movements(shop).values()
    assert countries["primary_key"] == ["code"]
    assert countries["columns"][0]["type"] == "VARCHAR(10)"
    assert _columns(staff) == [
        *("staff_id", "parent_staff_id", "code"),
        *("deleted_at", "created_at", "updated_at"),
    ]
    assert staff["columns"][2]["generator"] == {"reference": {}}
    assert offices["columns"][-1]["type"] == "TIMESTAMP(3)"


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        ((), "Destination type (mssql/mysql/postgresql/sqlite): give it with"),
        (("--destination-type", "oracle"), "'oracle' is not one of mssql, mysql"),
        (("--destination-type", "sqlite"), "give it with --connection"),
        (TARGET, "Name the tables with --movement NAME"),
        ((*TARGET, "--movement", "a"), "a: columns, as name type, ...: give it with"),
        ((*TARGET, "--movement", "a b"), "'a b' is not a table name"),
        ((*TARGET, *CUSTOMERS, *CUSTOMERS), "Two tables have the same name"),
        ((*TARGET, *CUSTOMERS, "--references", "x"), "references x, which is not one"),
        ((*TARGET, *CUSTOMERS, "--per-parent", "2"), "the first of its --references"),
        ((*TARGET, *CUSTOMERS, "--per-parent", "0"), "'0' is not a number of rows"),
        ((*TARGET, *CUSTOMERS, "--per-parent", "1-101"), "up to 100"),
        ((*TARGET, *CUSTOMERS, "--per-parent", "x"), "or a range such as 1-5"),
        (
            (*TARGET, *CUSTOMERS, "--per-parent", "2", "--rows", "5"),
            "give --per-parent, or --rows and --per-day",
        ),
        (
            (*(*TARGET, *CUSTOMERS, "--per-parent", "2"), "--references", "customers"),
            "per_parent needs one foreign key to customers, another",
        ),
        ((*TARGET, *CUSTOMERS, "--rows", "0"), "and not both 0"),
        ((*TARGET, *CUSTOMERS, "--per-day", "inf"), "must be 0 or more"),
        (
            (*TARGET, *CUSTOMERS, "--query", "x"),
            "--query is not for synthetic_to_rdbms",
        ),
        (
            (*TARGET, *CUSTOMERS, "--connection", "b", *CUSTOMERS),
            "has one --connection, not b, shop_write",
        ),
        ((*TARGET, *CUSTOMERS, "--schedule", "none"), "needs a --schedule"),
        ((*TARGET, "--movement", "a", "--columns", "x"), "'x' is not a column"),
        ((*TARGET, "--movement", "a", "--columns", "x int, x int"), "Two columns are"),
        ((*TARGET, "--movement", "a", "--columns", "x money"), "Column x: "),
        (
            (*TARGET, "--movement", "a", "--columns", "x interval day"),
            "synthetic data has no values of the type",
        ),
        (
            (
                *(*TARGET, *CUSTOMERS, "--key", "id", "--movement", "b", "--key", "id"),
                *("--columns", "x int", "--references", "customers"),
            ),
            "needs the column id, which is another key",
        ),
    ],
)
def test_a_pipeline_that_is_refused(shop, capsys, argv, message):
    assert run(*NEW, *START, "--no-input", *argv)[0] == 2
    assert message in capsys.readouterr().err
    assert list((shop / "pipelines").iterdir()) == []


def test_a_reverse_etl_takes_no_columns(shop, capsys):
    argv = ("new", "pipeline", "x", "--type", "reverse_etl_warehouse_to_rdbms")
    assert run(*argv, "--no-input", *CUSTOMERS)[0] == 2
    assert (
        "--columns is not for reverse_etl_warehouse_to_rdbms" in capsys.readouterr().err
    )


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("categories", "category"),
        ("addresses", "address"),
        ("boxes", "box"),
        ("orders", "order"),
        ("staff", "staff"),
        ("glass", "glass"),
    ],
)
def test_the_name_of_a_key(name, expected):
    assert singular(name) == expected


def test_the_commas_of_a_type_do_not_end_a_column():
    assert [str(kind) for kind in read_columns("a decimal(8, 2),b int").values()] == [
        *("DECIMAL(8, 2)", "INTEGER")
    ]


@pytest.mark.parametrize(
    ("table", "column", "kind", "expected", "review"),
    [
        ("customers", "name", "VARCHAR(50)", {"faker": "name"}, False),
        ("products", "name", "VARCHAR(50)", {"faker": "word"}, True),
        ("a", "first_name", "VARCHAR(50)", {"faker": "first_name"}, False),
        ("a", "work_email", "VARCHAR(50)", {"faker": "email"}, False),
        ("a", "country", "CHAR(2)", {"faker": "country_code"}, False),
        ("a", "country", "VARCHAR(50)", {"faker": "country"}, False),
        ("a", "status", "CHAR(1)", {"choice": {"values": ["A", "B", "C"]}}, True),
        ("a", "quantity", "INTEGER", {"poisson": {"lam": 2}, "min": 1}, False),
        ("a", "age", "SMALLINT", {"uniform": {"low": 18, "high": 80}}, False),
        ("a", "level", "SMALLINT", {"uniform": {"low": 1, "high": 100}}, True),
        ("a", "paid_on", "DATE", {"faker": "date_this_year"}, True),
        ("a", "deleted_at", "TIMESTAMP", {"constant": None}, False),
    ],
)
def test_the_first_generator_of_a_column(table, column, kind, expected, review):
    found = guess(table, column, types.parse(kind))
    assert yaml.safe_load(found.generator) == expected
    assert bool(found.review) is review


@pytest.mark.parametrize("name", ["x", "total", "email", "birth_date", "created_at"])
@pytest.mark.parametrize("kind", SUPPORTED)
def test_every_type_has_a_generator_that_debussy_accepts(name, kind):
    generator = yaml.safe_load(guess("a", name, types.parse(kind)).generator)
    read_column({"name": name, "type": kind, "generator": generator}, "a")
