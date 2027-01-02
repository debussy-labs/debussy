"""``debussy new pipeline`` of a ``data_vault`` and of a ``dimensional_model``."""

import json
import sqlite3

import pytest

from debussy.application.errors import ApplicationError
from debussy.application.new.headers import headers
from tests.test_cli_new import (  # noqa: F401
    WAREHOUSE,
    composition,
    folder,
    project,
    run,
)

START = ("--start-date", "2026-01-01")
SHOP = """
CREATE TABLE cities (city_id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE people (id INTEGER PRIMARY KEY, email TEXT, load_date DATE,
  home_id INTEGER REFERENCES cities, work_id INTEGER REFERENCES cities,
  boss_id INTEGER REFERENCES people, updated_at TIMESTAMP);
CREATE TABLE sales (sale_id INTEGER PRIMARY KEY, person_id INTEGER REFERENCES people,
  amount DECIMAL(10, 2), modified_at TIMESTAMP);
CREATE TABLE tags (tag_id INTEGER PRIMARY KEY, label TEXT, updated_at TIMESTAMP);
CREATE TABLE sale_tags (sale_id INTEGER REFERENCES sales, tag_id INTEGER REFERENCES tags,
  since DATE, updated_at TIMESTAMP, PRIMARY KEY (sale_id, tag_id));
CREATE TABLE notes (day DATE, author TEXT, PRIMARY KEY (day, author));
CREATE TABLE "2026_plan" (id INTEGER PRIMARY KEY, goal INTEGER);
INSERT INTO cities VALUES (1, 'Rio'), (2, 'Lima');
INSERT INTO people VALUES (1, 'a', NULL, 1, 2, 1, '2026-01-01 08:00:00');
INSERT INTO sales VALUES (10, 1, 5, '2026-01-01 08:00:00'),
  (11, 2, 7, '2026-01-01 08:00:00');
INSERT INTO tags VALUES (5, 'gift', '2026-01-01 08:00:00');
INSERT INTO sale_tags VALUES (10, 5, '2026-01-01', '2026-01-01 08:00:00');
"""
#: The databases that declare no key.
PLAIN = """
CREATE TABLE customers (id INTEGER, email TEXT, updated_at TIMESTAMP);
CREATE TABLE orders (code TEXT, order_id INTEGER, customer_id INTEGER, total REAL,
  updated_at TIMESTAMP);
CREATE TABLE logs (line TEXT);
"""
#: It reads the warehouse of the environment, so it names no source connection.
BIGQUERY = """
composition_type: bigquery_ingestion
name: events
source: {type: bigquery, name: web}
pipeline: {id: events, schedule: null, start_date: {year: 2026, month: 1, day: 1}}
movements:
  - name: visits
    raw_table_definition: ${DEBUSSY__PIPELINE_FOLDER}/visits.yaml
    extract_connection_id: google_cloud_debussy
    extraction_query: SELECT visit_id, page FROM web.visits
    data_partitioning:
      storage_partition_schema: _load_flag=incr/_ts_logical={{ logical_date }}
      destination_partition: "{{ logical_date.strftime('%Y%m%d') }}"
"""


def _ingest(project, monkeypatch, name, script):  # noqa: F811
    """A database ``name``, and its ingestion, with the same id."""
    file = project.parent / f"{name}_source.db"
    with sqlite3.connect(file) as connection:
        connection.executescript(script)
    connection.close()
    monkeypatch.setenv(
        f"DEBUSSY__CONNECTION__{name.upper()}",
        json.dumps({"type": "sqlite", "path": str(file)}),
    )
    code, out = run(
        *("new", "pipeline", name, "--type", "rdbms_ingestion", "--source", name),
        *("--no-input", *START),
    )
    assert code == 0, out


@pytest.fixture
def shop(project, monkeypatch):  # noqa: F811
    _ingest(project, monkeypatch, "store", SHOP)
    return project


@pytest.fixture
def plain(project, monkeypatch):  # noqa: F811
    _ingest(project, monkeypatch, "plain", PLAIN)
    return project


def _new(name, kind, *options, answers=None):
    no_input = () if answers is not None else ("--no-input",)
    command = ("new", "pipeline", name, "--type", kind, *START, *no_input, *options)
    return run(*command, answers=answers)


def _text(project, name):  # noqa: F811
    return (project / f"pipelines/{name}/composition.yaml").read_text()


def _run(name):
    file = f"pipelines/{name}/composition.yaml"
    dates = ("--logical-date", "2026-01-01", "--data-interval-end", "2026-01-02")
    code, out = run("run", file, "-q", *dates)
    assert code == 0, out


def _rows(sql):
    import duckdb

    with duckdb.connect(WAREHOUSE) as connection:
        return connection.execute(sql).fetchall()


def test_a_vault_and_its_star_from_the_keys_of_the_source(shop):
    pytest.importorskip("duckdb")
    code, out = _new("vault", "data_vault")
    assert code == 0, out
    model = composition(shop, "vault")
    begins = next(iter(model["table_definitions"]))
    assert model["updated_at"] == "updated_at"
    sources = {
        name.removeprefix(f"{begins}_"): item for name, item in model["sources"].items()
    }
    assert sources["people"] == {"keys": {"people": "id", "city": "home_id"}}
    assert sources["sales"] == {
        "keys": {"sale": "sale_id", "people": "person_id"},
        "updated_at": "modified_at",
    }
    assert sources["cities"] == {"keys": {"city": "city_id"}, "updated_at": None}
    assert model["links"]["sale_people"]["driving"] == ["sale"]
    assert "driving" not in model["links"]["sale_tag"]
    assert model["satellites"]["sale_tag"]["link"] == "sale_tag"
    assert model["satellites"]["people"]["columns"] == {
        "email": "email",
        "source_load_date": "load_date",
        "work_id": "work_id",
        "boss_id": "boss_id",
    }
    text = _text(shop, "vault")
    assert "# TODO: work_id also names cities" in text
    assert "# TODO: it has no key of one column" in text

    code, out = _new("star", "dimensional_model", "--from-vault", "vault")
    assert code == 0, out
    star = composition(shop, "star")
    assert star["data_vault"] == "../vault/composition.yaml"
    assert star["facts"]["sale"] == {
        "key": "sale",
        "through": ["sale_people", "people_city"],
        "dimensions": ["city", "people"],
        "columns": {"amount": "sale.amount"},
    }
    for name in ("store", "vault", "star"):
        _run(name)
    # The person of a sale who is not in the source yet.
    assert _rows(
        "SELECT sale_id, people_id, email, is_inferred FROM debussy_refined.fact_sale "
        "JOIN debussy_refined.dim_people USING (people_id) ORDER BY 1"
    ) == [(10, 1, "a", False), (11, 2, None, True)]


def test_a_star_from_the_keys_of_the_source(shop):
    pytest.importorskip("duckdb")
    code, out = _new("star", "dimensional_model", "--from-pipeline", "store")
    assert code == 0, out
    star = composition(shop, "star")
    assert star["sources"]["people"]["references"] == {
        "home_id": "cities",
        "work_id": "cities",
        "boss_id": "people",
    }
    assert star["facts"]["sale"]["dimensions"] == ["people"]
    text = _text(shop, "star")
    assert "# TODO: cities is reached in more than one way, from people.home_id" in text
    assert "# TODO: notes has no key of one column" in text
    for name in ("store", "star"):
        _run(name)
    assert _rows(
        "SELECT sale_id, people_id FROM debussy_refined.fact_sale ORDER BY 1"
    ) == [
        (10, 1),
        (11, 2),
    ]


def test_keys_that_nobody_confirmed_are_marked(plain):
    code, out = _new("star", "dimensional_model", "--from-pipeline", "plain")
    assert code == 0, out
    text = _text(plain, "star")
    assert "# TODO: guessed from the names of the columns: the key id." in text
    assert "the key order_id, customer_id of customers." in text
    assert "# TODO: logs has no key of one column: it is left out." in text
    assert composition(plain, "star")["facts"]["order"]["dimensions"] == ["customer"]


def test_the_user_confirms_or_changes_what_was_guessed(plain):
    answers = [
        "plain",
        *("", "nope", "none", "code"),  # the keys of customers, logs and orders
        "none",  # customer_id is of no table
        *("nope", "orders", "none"),  # the facts, then the dimensions
    ]
    code, out = _new("star", "dimensional_model", answers=answers)
    assert code == 0, out
    star = composition(plain, "star")
    assert "TODO: guessed" not in _text(plain, "star")
    assert star["sources"]["orders"]["key"] == "code"
    assert "references" not in star["sources"]["orders"]
    assert "dimensions" not in star


def test_a_vault_with_a_mistake(plain, capsys):
    assert _new("vault", "data_vault", "--from-pipeline", "plain")[0] == 0
    path = plain / "pipelines/vault/composition.yaml"
    path.write_text(path.read_text() + "typo: 1\n")
    assert _new("star", "dimensional_model", "--from-vault", "vault")[0] != 0
    assert "unknown keys typo" in capsys.readouterr().err


def test_two_ingestions_share_a_key(plain, monkeypatch):
    clients = (
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, phone TEXT);"
        "CREATE TABLE calls (id INTEGER PRIMARY KEY, order_id INTEGER);"
    )
    _ingest(plain, monkeypatch, "crm", clients + "CREATE TABLE deals (id INTEGER);")
    options = ("--from-pipeline", "plain", "--from-pipeline", "crm")
    code, out = _new("vault", "data_vault", *options)
    assert code == 0, out
    vault = composition(plain, "vault")
    assert len(vault["table_definitions"]) == 2
    of_customer = [
        name for name, item in vault["satellites"].items() if item["key"] == "customer"
    ]
    assert len(of_customer) == 2
    # An order is of the other system, whose database cannot declare it.
    assert vault["links"]["call_order"]["driving"] == ["call"]
    assert "columns: order_id of orders." in _text(plain, "vault")
    assert run("validate", "pipelines/vault/composition.yaml")[0] == 0
    code, out = _new("star", "dimensional_model", "--from-vault", "vault")
    assert code == 0, out
    columns = composition(plain, "star")["dimensions"]["customer"]["columns"]
    assert set(columns) == {"email", "phone"}
    # Another name for the customers of one of them.
    answers = [
        *("", "none", ""),  # the keys of customers, logs and orders
        *("", ""),  # customer_id of orders, and order_id of calls
        "",  # the key of deals
        *("Not One", "client", "", "", "", ""),  # what the keys are of
    ]
    code, out = _new("apart", "data_vault", *options, answers=answers)
    assert code == 0, out
    apart = composition(plain, "apart")
    keys = {key for item in apart["sources"].values() for key in item.get("keys", ())}
    assert keys == {"client", "order", "call", "customer", "deal"}


def test_a_key_that_two_links_give(project, monkeypatch):  # noqa: F811
    _ingest(
        project,
        monkeypatch,
        "store",
        "CREATE TABLE cities (id INTEGER PRIMARY KEY, name TEXT);"
        "CREATE TABLE people (id INTEGER PRIMARY KEY, email TEXT,"
        " city_id INTEGER REFERENCES cities);"
        "CREATE TABLE sales (id INTEGER PRIMARY KEY, amount INTEGER,"
        " person_id INTEGER REFERENCES people, city_id INTEGER REFERENCES cities);",
    )
    assert _new("vault", "data_vault")[0] == 0
    code, out = _new("star", "dimensional_model", "--from-vault", "vault")
    assert code == 0, out
    sale = composition(project, "star")["facts"]["sale"]
    assert sale["dimensions"] == ["city", "people"]
    text = _text(project, "star")
    assert "TODO: city is the one of the link sale_city, not of people_city" in text


def test_definitions_in_another_folder(plain):
    folder = plain / "pipelines/plain"  # noqa: F811
    (folder / "table_schemas").rename(folder / "definitions")
    path = folder / "composition.yaml"
    path.write_text(path.read_text().replace("table_schemas/", "definitions/"))
    code, out = _new("vault", "data_vault", "--from-pipeline", "plain")
    assert code == 0, out
    assert "table_definitions" not in composition(plain, "vault")


def test_no_fact_and_no_dimension(plain):
    answers = ["plain", "", "none", "", "", "none", "none"]
    with pytest.raises(ApplicationError, match="No star schema comes from this"):
        _new("star", "dimensional_model", answers=answers)
    assert not (plain / "pipelines/star").exists()


def test_an_ingestion_with_no_connection_to_read(project):  # noqa: F811
    folder = project / "pipelines/events"  # noqa: F811
    folder.mkdir()
    folder.joinpath("visits.yaml").write_text(
        "type_system: iso\npartitioning: null\n"
        "fields:\n- {name: visit_id, data_type: BIGINT}\n- {name: page, data_type: VARCHAR}\n"
    )
    folder.joinpath("composition.yaml").write_text(BIGQUERY)
    code, out = _new("star", "dimensional_model", "--from-pipeline", "events")
    assert code == 0, out
    assert "TODO: guessed from the names of the columns: the key visit_id" in _text(
        project, "star"
    )


def test_a_source_that_cannot_be_read(shop, monkeypatch):
    connection = json.dumps({"type": "sqlite", "path": "gone.db"})
    monkeypatch.setenv("DEBUSSY__CONNECTION__STORE", connection)
    code, out = _new("vault", "data_vault", "--from-pipeline", "store")
    assert code == 0, out
    assert "The keys of store are not the ones that its source declares" in out
    assert "TODO: guessed" in _text(shop, "vault")


@pytest.mark.parametrize(
    ("kind", "options", "message"),
    [
        ("rdbms_ingestion", ("--from-vault", "a"), "--from-vault is not for rdbms"),
        ("data_vault", ("--from-pipeline", "nope"), "'nope' is not an ingestion"),
        ("data_vault", ("--from-vault", "nope"), "--from-vault is not for data_vault"),
        ("data_vault", ("--movement", "a"), "--movement and its options are not for"),
        ("dimensional_model", ("--from-vault", "plain"), "'plain' is not a data_vault"),
        ("dimensional_model", ("--from-vault", "a", "--from-pipeline", "b"), "not both"),
        ("sql_transformation", ("--from-pipeline", "a", "--from-pipeline", "b"),
         "takes one --from-pipeline"),
    ],
)  # fmt: skip
def test_a_model_that_is_refused(plain, capsys, kind, options, message):
    code, out = _new("model", kind, *options)
    assert code != 0
    assert message in out + capsys.readouterr().err
    assert not (plain / "pipelines/model").exists()


def test_no_ingestion_and_no_key(project, monkeypatch, capsys):  # noqa: F811
    assert _new("star", "dimensional_model")[0] != 0
    assert "Name an ingestion of the project" in capsys.readouterr().err
    _ingest(project, monkeypatch, "log", "CREATE TABLE logs (line TEXT);")
    assert _new("star", "dimensional_model")[0] != 0
    assert "No table has a key of one column" in capsys.readouterr().err
    assert _new("vault", "data_vault")[0] != 0
    assert "at least one table needs keys" in capsys.readouterr().err


#: An order is the header of its items. Its payments name it too, as details of it.
ORDERS = """
CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE customer_addresses (id INTEGER PRIMARY KEY, street TEXT,
  customer_id INTEGER REFERENCES customers);
CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, ordered_at TIMESTAMP,
  customer_id INTEGER REFERENCES customers);
CREATE TABLE order_items (id INTEGER PRIMARY KEY, quantity INTEGER, order_status TEXT,
  order_id INTEGER REFERENCES orders);
CREATE TABLE order_payments (id INTEGER PRIMARY KEY, amount INTEGER,
  order_id INTEGER REFERENCES orders, item_id INTEGER REFERENCES order_items);
INSERT INTO customers VALUES (1, 'ana');
INSERT INTO orders VALUES (7, 'paid', '2026-01-01 08:00:00', 1);
INSERT INTO order_items VALUES (1, 2, 'sent', 7), (2, 3, 'sent', 7);
"""
NOTE = "# The columns of the order repeat in each of its rows: do not add them up."


@pytest.fixture
def orders(project, monkeypatch):  # noqa: F811
    _ingest(project, monkeypatch, "store", ORDERS)
    return project


def test_the_header_of_a_fact_is_a_degenerate_dimension(orders):
    pytest.importorskip("duckdb")
    code, out = _new("star", "dimensional_model", "--from-pipeline", "store")
    assert code == 0, out
    star = composition(orders, "star")
    assert set(star["dimensions"]) == {"customer"}
    assert star["facts"]["order_item"] == {
        "from": "order_items",
        "dimensions": ["customer"],
        "columns": {
            "order_id": "order_items.order_id",
            "quantity": "order_items.quantity",
            "order_status": "order_items.order_status",
            "order_order_status": "orders.status",
            "ordered_at": "orders.ordered_at",
        },
    }
    assert NOTE in _text(orders, "star")
    # It reaches the order in two ways, so it has only the key.
    payment = star["facts"]["order_payment"]
    assert payment["columns"] == {
        "order_id": "order_payments.order_id",
        "amount": "order_payments.amount",
    }
    for name in ("store", "star"):
        _run(name)
    assert _rows(
        "SELECT quantity, order_id, customer_id, order_order_status "
        "FROM debussy_refined.fact_order_item ORDER BY 1"
    ) == [(2, 7, 1, "paid"), (3, 7, 1, "paid")]


def test_the_header_of_a_fact_over_a_vault(orders):
    assert _new("vault", "data_vault", "--from-pipeline", "store")[0] == 0
    code, out = _new("star", "dimensional_model", "--from-vault", "vault")
    assert code == 0, out
    star = composition(orders, "star")
    assert "order" not in star["dimensions"]
    (payment,) = [f for name, f in star["facts"].items() if name == "order_payment"]
    assert payment["keys"] == ["order"]
    assert payment["columns"]["order_status"] == "order.status"
    assert NOTE in _text(orders, "star")


def test_the_user_wants_a_dimension_of_the_header(orders):
    answers = ["order_item", "customer,order"]
    options = ("--from-vault", "vault")
    assert _new("vault", "data_vault", "--from-pipeline", "store")[0] == 0
    code, out = _new("star", "dimensional_model", *options, answers=answers)
    assert code == 0, out
    star = composition(orders, "star")
    assert star["facts"]["order_item"]["dimensions"] == ["customer", "order"]
    assert "keys" not in star["facts"]["order_item"]
    answers = ["store", "order_items", "customers,orders"]
    code, out = _new("tables", "dimensional_model", answers=answers)
    assert code == 0, out
    star = composition(orders, "tables")
    assert star["facts"]["order_item"]["dimensions"] == ["customer", "order"]
    assert NOTE not in _text(orders, "tables")


def test_a_header_that_is_a_fact_too(orders):
    answers = ["store", "orders,order_items", "customers"]
    code, out = _new("tables", "dimensional_model", answers=answers)
    assert code == 0, out
    item = composition(orders, "tables")["facts"]["order_item"]
    assert set(item["columns"]) == {"order_id", "quantity", "order_status"}


@pytest.mark.parametrize(
    ("references", "found"),
    [
        ({"order_item": ["order"], "order": ["customer"]}, {"order_item": "order"}),
        ({"order_item": ["order"], "order": []}, {}),
        # A dimension, whom the orders refer to.
        (
            {
                "customer_address": ["customer"],
                "customer": ["city"],
                "order": ["customer"],
            },
            {},
        ),
        ({"payment": ["rental"], "rental": ["customer"]}, {}),
        ({"invoiceline": ["invoice"], "invoice": ["invoice", "client"]},
         {"invoiceline": "invoice"}),
    ],
)  # fmt: skip
def test_what_is_a_header(references, found):
    assert headers(references) == found
