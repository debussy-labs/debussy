"""``debussy new pipeline --type sql_transformation``."""

import sqlite3

import pytest

from debussy.application.errors import ApplicationError
from debussy.application.new.sql_transformation import RawTable, _last_versions
from tests.test_cli_new import (  # noqa: F401
    WAREHOUSE,
    composition,
    folder,
    project,
    run,
)

NEW = ("new", "pipeline", "trusted", "--type", "sql_transformation")
START = ("--start-date", "2026-01-01")
RAW = ("--from-pipeline", "raw")
TOTALS = (
    "SELECT customer, SUM(total) AS total "
    "FROM ${DEBUSSY__TRUSTED_DATASET}.orders GROUP BY customer;"
)


@pytest.fixture
def shop(project):  # noqa: F811
    """A project with an ingestion of ``orders`` (incremental) and ``countries`` (full)."""
    code, _ = run(
        *("new", "pipeline", "raw", "--type", "rdbms_ingestion", "--no-input"),
        *("--source", "shop_db", *START),
    )
    assert code == 0
    return project


@pytest.fixture
def no_key(shop, tmp_path):
    """The shop, whose source declares no primary key for ``orders``."""
    with sqlite3.connect(tmp_path / "shop.db") as source:
        source.executescript(
            "CREATE TABLE plain AS SELECT * FROM orders; DROP TABLE orders;"
            "ALTER TABLE plain RENAME TO orders"
        )
    source.close()
    return shop


def _sql(project, name):  # noqa: F811
    return (project / f"pipelines/trusted/sql/{name}.sql").read_text()


def _run(name, day):
    file = f"pipelines/{name}/composition.yaml"
    dates = (f"2026-01-0{day}", "--data-interval-end", f"2026-01-0{day + 1}")
    return run("run", file, "-q", "--logical-date", *dates)[0]


def _rows(sql):
    import duckdb

    with duckdb.connect(WAREHOUSE) as connection:
        return connection.execute(sql).fetchall()


def test_from_an_ingestion_to_the_last_versions(shop, tmp_path):
    pytest.importorskip("duckdb")
    code, out = run(
        *(*NEW, *START, "--no-input", "--from-pipeline", "raw"),
        *("--movement", "orders", "--key", "ID"),
        *("--movement", "totals", "--query", TOTALS),
        *("--destination", "${DEBUSSY__REFINED_DATASET}.totals"),
    )
    assert code == 0
    assert "TODO" not in out
    assert "after the ingestion ends" in out
    movements = {m["name"]: m for m in composition(shop, "trusted")["movements"]}
    assert set(movements) == {"orders", "countries", "totals"}
    assert movements["orders"] == {
        "name": "orders",
        "query_file": "sql/orders.sql",
        "destination_table": "${DEBUSSY__TRUSTED_DATASET}.orders",
    }
    assert _sql(shop, "totals") == TOTALS.removesuffix(";") + "\n"
    assert run("validate", "pipelines/trusted/composition.yaml")[0] == 0

    assert _run("raw", 1) == 0
    source = sqlite3.connect(tmp_path / "shop.db")
    source.executescript(
        "UPDATE orders SET total = 99.5, Updated_At = '2026-01-02 11:00:00' WHERE id = 1;"
        "DELETE FROM countries WHERE code = 'PT'"
    )
    source.close()
    assert _run("raw", 2) == 0
    assert _rows("SELECT count(*) FROM debussy_raw.sqlite_shop_orders") == [(3,)]
    assert _run("trusted", 2) == 0
    assert _rows("SELECT id, total FROM debussy_trusted.orders ORDER BY id") == [
        (1, 99.5),
        (2, 20),
    ]
    assert _rows("SELECT * FROM debussy_trusted.countries") == [("BR", 1)]
    assert _rows("SELECT * FROM debussy_refined.totals ORDER BY customer") == [
        ("ana", 99.5),
        ("bia", 20),
    ]


def test_from_the_answers(no_key, tmp_path):
    (tmp_path / "totals.sql").write_text(TOTALS)
    code, _ = run(
        *(*NEW, *START),
        answers=[
            *("raw", "code", "id, customer"),
            *("totals", "big", ""),
            *(str(tmp_path / "totals.sql"), "SELECT 1 AS one"),
        ],
    )
    assert code == 0
    assert 'PARTITION BY "id", "customer"' in _sql(no_key, "orders")
    assert "_load_flag" not in _sql(no_key, "orders")
    assert "SUM(total)" in _sql(no_key, "totals")
    assert _sql(no_key, "big") == "SELECT 1 AS one\n"


def test_the_guessed_key_is_only_for_the_user_to_confirm(no_key):
    code, out = run(*NEW, *START, "--no-input", "--from-pipeline", "raw")
    assert code == 0
    assert "have a TODO in their SQL: orders." in out
    assert _sql(no_key, "orders").startswith("-- TODO: ")
    # Enter takes the guess.
    code, out = run(
        *(*NEW, *START, "--force", "--from-pipeline", "raw"), answers=["", ""]
    )
    assert code == 0
    assert 'PARTITION BY "id"' in _sql(no_key, "orders")
    code, out = run(
        *(*NEW, *START, "--force", "--from-pipeline", "raw"), answers=["none", ""]
    )
    assert code == 0
    assert "TODO" in out


def test_the_primary_key_of_the_source_is_not_asked(shop):
    code, out = run(*NEW, *START, *RAW, "--no-input")
    assert code == 0
    assert "TODO" not in out
    assert 'PARTITION BY "id"' in _sql(shop, "orders")


def test_a_primary_key_of_two_columns_and_one_that_is_renamed(shop, tmp_path):
    with sqlite3.connect(tmp_path / "shop.db") as source:
        source.executescript(
            "DROP TABLE orders; CREATE TABLE orders (id INTEGER, customer TEXT, "
            "PRIMARY KEY (customer, id))"
        )
    source.close()
    assert run(*NEW, *START, *RAW, "--no-input")[0] == 0
    assert 'PARTITION BY "customer", "id"' in _sql(shop, "orders")
    with sqlite3.connect(tmp_path / "shop.db") as source:
        source.executescript(
            "DROP TABLE orders; CREATE TABLE orders (number INTEGER PRIMARY KEY)"
        )
    source.close()
    assert run(*NEW, *START, *RAW, "--no-input", "--force")[0] == 0
    assert _sql(shop, "orders").startswith("-- TODO: ")


@pytest.mark.parametrize("connection", [None, '{"type": "sqlite", "path": "gone.db"}'])
def test_a_source_that_cannot_be_read(shop, monkeypatch, connection):
    if connection is None:
        monkeypatch.delenv("DEBUSSY__CONNECTION__SHOP_DB")
    else:
        monkeypatch.setenv("DEBUSSY__CONNECTION__SHOP_DB", connection)
    code, out = run(*NEW, *START, *RAW, "--no-input")
    assert code == 0
    assert "The keys of raw are not the ones that its source declares" in out
    assert _sql(shop, "orders").startswith("-- TODO: ")


def test_the_ingestion_by_its_file_and_a_table_from_the_users_own_sql(shop):
    code, _ = run(
        *(*NEW, *START, "--no-input", "--key", "id"),
        *("--from-pipeline", "pipelines/raw/composition.yaml"),
        *("--movement", "countries", "--query", "SELECT 1 AS code"),
    )
    assert code == 0
    assert _sql(shop, "countries") == "SELECT 1 AS code\n"
    assert 'PARTITION BY "id"' in _sql(shop, "orders")


def test_a_project_with_no_ingestion(project):  # noqa: F811
    code, out = run(*NEW, *START, answers=["one", "", "SELECT 1 AS one"])
    assert code == 0
    assert "ingestion" not in out
    assert [m["name"] for m in composition(project, "trusted")["movements"]] == ["one"]


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        ((), "Name an ingestion with --from-pipeline, or the tables with --movement"),
        (("--from-pipeline", "x"), "'x' is not an ingestion of the project: raw"),
        ((*RAW, "--key", "x"), "orders: the key 'x' is not of its columns: id, cust"),
        ((*RAW, "--key", ","), "the key ',' is not of its columns"),
        ((*RAW, "--movement", "a"), "a: its SELECT, or a .sql file with it: give it"),
        (("--query", "x", "--movement", "a"), "--query is not for every movement of a"),
        (("--movement", "a", "--rows", "1"), "--rows is not for sql_transformation"),
        (("--movement", "a", "--movement", "a"), "More than one movement is named a"),
        (("--movement", "a", "--query", ";"), "a: the query is empty"),
        (
            ("--movement", "a", "--query", "x", "--query-file", "y"),
            "a: give only one of --query, --query-file",
        ),
        (
            ("--movement", "a", "--query", "SELECT 1", "--key", "id"),
            "--key is for a table of the ingestion",
        ),
        (
            ("--movement", "a", "--query", "SELECT 1", "--destination", "a"),
            "destination_table must be <schema>.<table>",
        ),
        (
            (
                *("--movement", "a"),
                *("--query", "SELECT * FROM ${DEBUSSY__TRUSTED_DATASET}.a"),
            ),
            "a depends on itself",
        ),
    ],
)
def test_a_pipeline_that_is_refused(shop, capsys, argv, message):
    assert run(*NEW, *START, "--no-input", *argv)[0] == 2
    assert message in capsys.readouterr().err
    assert not (shop / "pipelines/trusted").exists()


def test_a_name_asked_twice(no_key):
    with pytest.raises(ApplicationError, match="named orders"):
        run(*NEW, *START, *RAW, answers=["id", "orders"])


def test_another_type_takes_no_ingestion(shop, capsys):
    argv = ("new", "pipeline", "x", "--type", "rdbms_ingestion", *RAW)
    assert run(*argv, "--no-input")[0] == 2
    assert "--from-pipeline is not for rdbms_ingestion" in capsys.readouterr().err


def test_an_ingestion_with_no_table_definition(shop, capsys):
    file = shop / "pipelines/raw/composition.yaml"
    lines = file.read_text().splitlines()
    kept = [
        "    raw_table_definition: null" if "raw_table_def" in x else x for x in lines
    ]
    file.write_text("\n".join(kept))
    assert run(*NEW, *START, *RAW, "--no-input")[0] == 2
    assert "has no raw_table_definition" in capsys.readouterr().err


def test_a_warehouse_that_debussy_writes_no_sql_for(shop, capsys, monkeypatch):
    module = "debussy.application.new.sql_transformation.declared"
    monkeypatch.setattr(module, lambda name: {"other": {}})
    assert run(*NEW, *START, *RAW, "--no-input")[0] == 2
    assert "a sql_transformation is written for other" in capsys.readouterr().err


def test_the_sql_of_bigquery():
    table = RawTable(
        "orders", "mysql_my-shop_orders", ("id", "order"), ("_ts_ingestion",), False
    )
    sql = _last_versions(table, ("id",), "`")
    assert "FROM ${DEBUSSY__RAW_DATASET}.`mysql_my-shop_orders`" in sql
    assert "PARTITION BY `id`\n      ORDER BY _ts_ingestion DESC\n" in sql


def test_a_full_load_with_no_window():
    table = RawTable("codes", "mysql_shop_codes", ("code",), ("_ts_ingestion",), True)
    assert _last_versions(table, (), '"').endswith(
        "WHERE _ts_ingestion = "
        "(SELECT MAX(_ts_ingestion) FROM ${DEBUSSY__RAW_DATASET}.mysql_shop_codes)"
    )
