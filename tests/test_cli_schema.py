"""``debussy schema generate`` and ``check``, on a SQLite source."""

import io
import json
import sqlite3

import pytest
import yaml

from debussy.application.errors import ApplicationError
from debussy.application.schema import definition
from debussy.application.schema.definition import SourceColumn, holds
from debussy.core.contracts.table import Table
from debussy.core.contracts.types import NativeColumn, parse
from debussy.engine.source import Source, source_entry
from debussy.interface import cli
from debussy.routing.query import Query

COMPOSITION = """\
composition_type: rdbms_ingestion
os_env_prefix: SHOP
name: shop
source: {type: sqlite, name: shop, connection: shop_db}
pipeline: {id: shop, schedule: "@daily", start_date: {year: 2026, month: 1, day: 1}}
movements:
  - name: orders
    extraction_query: >
      SELECT id, customer, total FROM orders
      WHERE updated_at >= '{{ ${SHOP_WINDOW_START} }}'
    extract_connection_id: local
    raw_table_definition: ${DEBUSSY__PIPELINE_FOLDER}/orders.yaml
    data_partitioning:
      storage_partition_schema: _load_flag=incr/_ts_window_start={{ ${SHOP_WINDOW_START} }}/region=br
      destination_partition: "{{ data_interval_start.strftime('%Y%m%d%H') }}"
  - name: clients
    extraction_query: SELECT name FROM clients
    extract_connection_id: local
    data_partitioning: {storage_partition_schema: _load_flag=full}
"""
ENVIRONMENT = """\
name: test
warehouse: {type: duckdb}
layers:
  raw: {raw_vault_bucket: ./lake/raw, raw_dataset: raw}
  clean: {trusted_dataset: trusted}
  reverse_etl:
    {reverse_etl_bucket: ./lake/retl, reverse_etl_dataset: retl, temp_dataset: temp}
"""


def alter(path, sql):
    connection = sqlite3.connect(path)
    connection.executescript(sql)
    connection.close()


@pytest.fixture
def project(tmp_path, monkeypatch):
    alter(
        tmp_path / "shop.db",
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT NOT NULL,"
        " total NUMERIC, updated_at TIMESTAMP); CREATE TABLE clients (name TEXT);",
    )
    (tmp_path / "composition.yaml").write_text(COMPOSITION)
    (tmp_path / "environment.yaml").write_text(ENVIRONMENT)
    monkeypatch.setenv(
        "DEBUSSY__CONNECTION__SHOP_DB",
        json.dumps({"type": "sqlite", "path": str(tmp_path / "shop.db")}),
    )
    return tmp_path


def schema(project, action, *argv, pipeline="composition.yaml"):
    out = io.StringIO()
    code = cli.main(["schema", action, str(project / pipeline), *argv], out=out)
    return code, out.getvalue()


def test_generate_writes_a_definition_per_movement(project, capsys):
    code, out = schema(project, "generate")
    assert code == 0
    text = (project / "orders.yaml").read_text()
    assert "data_type: VARCHAR  # TODO: NUMERIC without a precision" in text
    assert "orders.total is written as VARCHAR with a TODO" in capsys.readouterr().err
    written = yaml.safe_load(text)
    assert written["type_system"] == "iso"
    assert written["fields"][:3] == [
        {"name": "id", "data_type": "BIGINT", "constraint": "REQUIRED"},
        {"name": "customer", "data_type": "VARCHAR", "constraint": "REQUIRED"},
        {"name": "total", "data_type": "VARCHAR"},
    ]
    assert [f["name"] for f in written["fields"][3:]] == [
        "_load_flag",
        "_ts_window_start",
        "region",
        "_hash_key",
    ]
    assert written["partitioning"] == {
        "field": "_ts_window_start",
        "type": "time",
        "granularity": "HOUR",
    }
    # The movement that names no file gets one, and the key to add.
    assert (project / "table_schemas/clients.yaml").is_file()
    assert (
        "raw_table_definition: ${DEBUSSY__PIPELINE_FOLDER}/table_schemas/clients.yaml"
    ) in out
    assert (
        Table.load_from_file(str(project / "orders.yaml")).partitioning.type == "HOUR"
    )


def test_generate_keeps_a_file_unless_forced(project):
    (project / "orders.yaml").write_text("mine")
    code, out = schema(project, "generate", "--movement", "orders")
    assert code == 0
    assert "kept" in out
    assert (project / "orders.yaml").read_text() == "mine"
    assert not (project / "table_schemas").exists()
    schema(project, "generate", "--movement", "orders", "--force")
    assert "type_system: iso" in (project / "orders.yaml").read_text()


def test_check_lists_what_changed_in_the_source(project):
    schema(project, "generate", "--movement", "orders")
    assert schema(project, "check", "--movement", "orders") == (0, "orders: ok\n")
    # The user resolved the TODO.
    file = project / "orders.yaml"
    file.write_text(file.read_text().replace("VARCHAR  # TODO", "DECIMAL(12, 2)  #"))
    assert schema(project, "check", "--movement", "orders")[0] == 0
    alter(
        project / "shop.db",
        "DROP TABLE orders; CREATE TABLE orders"
        " (id INTEGER, customer BLOB, total NUMERIC, updated_at TIMESTAMP)",
    )
    file.write_text(file.read_text().replace("name: id", "name: old_id"))
    code, out = schema(project, "check", "--movement", "orders")
    assert code == 1
    assert out.splitlines() == [
        "orders: differs",
        "  missing  id (BIGINT)",
        "  retyped  customer: VARCHAR, now VARBINARY",
        "  extra    old_id (BIGINT)",
    ]
    code, out = schema(project, "check", "--movement", "orders", "--json")
    assert code == 1
    assert json.loads(out) == {
        "ok": False,
        "movements": [
            {
                "name": "orders",
                "ok": False,
                "differences": [
                    {
                        "kind": "missing",
                        "column": "id",
                        "declared": None,
                        "source": "BIGINT",
                    },
                    {
                        "kind": "retyped",
                        "column": "customer",
                        "declared": "VARCHAR",
                        "source": "VARBINARY",
                    },
                    {
                        "kind": "extra",
                        "column": "old_id",
                        "declared": "BIGINT",
                        "source": None,
                    },
                ],
                "new_columns": [],
                "new_columns_error": None,
            }
        ],
    }


def test_a_definition_in_the_pipeline_is_compared_and_not_written(project):
    inline = COMPOSITION.replace(
        "raw_table_definition: ${DEBUSSY__PIPELINE_FOLDER}/orders.yaml",
        "raw_table_definition: {type_system: iso, fields: [{name: id, data_type: BIGINT}]}",
    )
    (project / "inline.yaml").write_text(inline)
    only = ("--movement", "orders")
    code, out = schema(project, "generate", *only, pipeline="inline.yaml")
    assert (code, "in the pipeline" in out) == (0, True)
    code, out = schema(project, "check", *only, pipeline="inline.yaml")
    assert code == 1
    assert "missing  customer (VARCHAR)" in out


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (
            ("--movement", "nope"),
            "No movement 'nope': the movements are orders, clients",
        ),
        (("--movement", "clients"), "clients has no raw_table_definition"),
        (("--movement", "orders"), "debussy schema generate writes it"),
    ],
)
def test_what_check_cannot_read_exits_with_2(project, capsys, argv, message):
    assert schema(project, "check", *argv)[0] == 2
    assert message in capsys.readouterr().err


def test_a_query_that_fails_names_its_movement(project, capsys):
    text = COMPOSITION.replace("SELECT name FROM", "SELECT nope FROM")
    (project / "composition.yaml").write_text(text)
    assert schema(project, "generate")[0] == 2
    assert "clients: cannot describe the extraction query" in capsys.readouterr().err
    assert not (project / "orders.yaml").exists()


def test_a_pipeline_without_a_source_fails_with_a_message(project, capsys):
    (project / "composition.yaml").write_text(
        "composition_type: reverse_etl_warehouse_to_rdbms\n"
    )
    assert schema(project, "check")[0] == 2
    assert "rdbms_ingestion is the only one" in capsys.readouterr().err


def test_an_extraction_query_with_a_broken_template(project, capsys):
    path = project / "composition.yaml"
    path.write_text(
        path.read_text().replace("SELECT name FROM", "SELECT '{{ nope( }}' FROM")
    )
    assert schema(project, "check")[0] == 2
    assert "clients: cannot render the extraction query" in capsys.readouterr().err


def test_a_missing_database_file_is_not_created(project, capsys, monkeypatch):
    path = project / "nope.db"
    monkeypatch.setenv(
        "DEBUSSY__CONNECTION__SHOP_DB",
        json.dumps({"type": "sqlite", "path": str(path)}),
    )
    assert schema(project, "check")[0] == 2
    assert "does not exist" in capsys.readouterr().err
    assert not path.exists()


def test_a_comment_and_a_type_the_warehouse_lacks():
    columns = definition.source_columns(
        [
            NativeColumn("price$", "x", comment='Net: "${PRICE}"\n# in $$'),
            NativeColumn("area", "geometry"),
        ],
        lambda column: "BIGINT" if column.type == "x" else "DECIMAL(76, 2)",
        "duckdb",
    )
    assert columns[1].type == "DECIMAL(76, 2)"
    assert "38" in columns[1].reason
    text = definition.render(columns, [], "DAY")
    assert "partitioning" not in text
    from yaml_env_var_parser import load

    field = load(io.StringIO(text))["fields"][0]
    assert field["name"] == "price$"
    assert field["description"] == 'Net: "{PRICE}" # in $'


@pytest.mark.parametrize(
    ("declared", "source", "expected"),
    [
        ("BIGINT", "INTEGER", True),
        ("SMALLINT", "INTEGER", False),
        ("DECIMAL(20, 0)", "BIGINT", True),
        ("DECIMAL(20, 2)", "BIGINT", False),
        ("DECIMAL(12, 4)", "DECIMAL(10, 2)", True),
        ("DECIMAL(10, 4)", "DECIMAL(10, 2)", False),
        ("VARCHAR", "CHAR(3)", True),
        ("VARCHAR(20)", "VARCHAR(50)", False),
        ("VARCHAR(20)", "VARCHAR", False),
        ("VARCHAR", "JSON", True),
        ("VARCHAR", "BIGINT", False),
        ("TIMESTAMP", "TIMESTAMP(3)", True),
        ("TIMESTAMP(3)", "TIMESTAMP", False),
        ("TIMESTAMP WITH TIME ZONE", "TIMESTAMP", False),
        ("DOUBLE PRECISION", "REAL", True),
        ("REAL", "DOUBLE PRECISION", False),
        ("INTERVAL YEAR TO MONTH", "INTERVAL DAY TO SECOND", False),
        ("BIGINT ARRAY", "INTEGER ARRAY", True),
        ("BIGINT", "INTEGER ARRAY", False),
    ],
)
def test_whether_a_declared_type_holds_the_source_one(declared, source, expected):
    assert holds(parse(declared), parse(source)) is expected


def test_an_array_is_compared_by_its_values():
    table = Table.load_from_dict(
        {
            "type_system": "iso",
            "fields": [{"name": "tags", "data_type": "VARCHAR ARRAY"}],
        }
    )
    column = SourceColumn("tags", "VARCHAR ARRAY", True, None)
    assert definition.differences(table, [column], []) == []


def define(project):
    schema(project, "generate")
    text = COMPOSITION.replace(
        "    data_partitioning: {storage",
        "    raw_table_definition: ${DEBUSSY__PIPELINE_FOLDER}/table_schemas/clients.yaml\n"
        "    data_partitioning: {storage",
    )
    (project / "composition.yaml").write_text(text)
    return text


def test_check_warns_of_a_new_column_and_strict_fails(project):
    text = define(project)
    assert schema(project, "check", "--strict") == (0, "orders: ok\nclients: ok\n")
    alter(project / "shop.db", "ALTER TABLE orders ADD COLUMN email VARCHAR(80)")
    new = "  new      email (VARCHAR): in the source table, not in the extraction query"
    assert schema(project, "check") == (0, f"orders: ok\n{new}\nclients: ok\n")
    code, out = schema(project, "check", "--strict")
    assert (code, out) == (1, f"orders: differs\n{new}\nclients: ok\n")
    for strict in ((), ("--strict",)):
        code, out = schema(project, "check", "--json", *strict)
        result = json.loads(out)
        assert (code, result["ok"]) == ((1, False) if strict else (0, True))
        assert result["movements"][0]["new_columns"] == [
            {"column": "email", "source": "VARCHAR"}
        ]
        assert result["movements"][1]["ok"] is True
    # A column left out on purpose is not reported.
    left_out = text.replace("total FROM", "total /* left out: Email, ssn */ FROM")
    assert left_out != text
    (project / "composition.yaml").write_text(left_out)
    assert schema(project, "check", "--strict") == (0, "orders: ok\nclients: ok\n")


def test_check_says_when_it_cannot_look_for_new_columns(project, monkeypatch):
    text = define(project)
    only = ("--strict", "--movement", "clients")

    def denied(source, table):
        raise ApplicationError(f"cannot describe {table}: denied")

    monkeypatch.setattr(Source, "describe_table", denied)
    assert schema(project, "check", *only) == (
        0,
        "clients: ok\n  not checked for new columns: cannot describe clients: denied\n",
    )
    code, out = schema(project, "check", *only, "--json")
    (movement,) = json.loads(out)["movements"]
    assert (code, movement["ok"]) == (0, True)
    assert movement["new_columns_error"] == "cannot describe clients: denied"
    joined = "SELECT c.name FROM clients c JOIN orders o ON o.customer = c.name"
    (project / "composition.yaml").write_text(
        text.replace("SELECT name FROM clients", joined)
    )
    assert schema(project, "check", *only) == (
        0,
        "clients: ok\n"
        "  not checked for new columns: the query is not a plain SELECT from one table\n",
    )


@pytest.mark.parametrize(
    ("sql", "table"),
    [
        ("select id from orders", "orders"),
        ("SELECT * FROM shop.orders AS o WHERE a IN (1, 2)", "shop.orders"),
        (
            "SELECT [id] FROM [db].[dbo].[My Orders] o ORDER BY 1, 2",
            "[db].[dbo].[My Orders]",
        ),
        ("SELECT `id` FROM `my-shop`.`orders`", "`my-shop`.`orders`"),
        ("SELECT EXTRACT(YEAR FROM at) AS y FROM orders -- FROM x", "orders"),
        ("SELECT id FROM a WHERE id IN (SELECT id FROM b)", "a"),
        ("SELECT 'it''s FROM b' AS t FROM a", "a"),
        ("SELECT id FROM a, b", None),
        ("SELECT id FROM a x, b", None),
        ("SELECT id FROM a CROSS JOIN b", None),
        ("SELECT id FROM a UNION ALL SELECT id FROM b", None),
        ("SELECT id FROM a GROUP BY id", None),
        ("SELECT id FROM (SELECT id FROM a) q", None),
        ("SELECT id FROM read_rows('a')", None),
        ("WITH q AS (SELECT 1 AS id) SELECT id FROM q", None),
        ("SELECT 1", None),
        ("SELECT 1 FROM", None),
        ("", None),
    ],
)
def test_the_table_of_a_query(sql, table):
    assert Query(sql).table == table


@pytest.mark.parametrize(
    ("source", "table"),
    [
        ("ONLY public.orders", "public.orders"),
        ("ONLY orders", "orders"),
        ('oNlY /* parent */ "Shop"."My Orders" AS o', '"Shop"."My Orders"'),
        ('"only" AS o', '"only"'),
        ("only.orders", "only.orders"),
        ("only AS o", "only"),
        ("only WHERE id > 0", "only"),
        ("only", "only"),
    ],
)
def test_only_before_a_table_name(source, table):
    query = Query(f"SELECT id FROM {source}")
    assert query.table == table
    assert query.single_table == table
    assert "id" in query.names()
    assert not {"only", "public", "orders", "shop", "my orders"} & query.names()


@pytest.mark.parametrize(
    ("database", "table"),
    [("postgresql", "orders"), ("postgres", "orders"), ("sqlite", "only")],
)
def test_only_can_be_a_table_with_an_alias(database, table):
    source = Source(source_entry(database), None, str)
    query = source.query_info("SELECT id FROM only orders")
    assert query.single_table == table


def test_the_names_and_the_columns_left_out_of_a_query():
    query = Query(
        'SELECT o.id, UPPER("Name") AS label, CAST(at AS date) d /* left out: SSN, [e mail] */'
        " FROM orders o WHERE deleted = 'no' /* email */"
    )
    names = query.names()
    assert {"id", "name", "at", "deleted"} <= names
    assert not {"orders", "upper", "date", "label", "no", "email", "ssn"} & names
    assert query.left_out == {"ssn", "e mail"}


@pytest.mark.parametrize(
    "comment",
    [
        "-- left out: email, phone",
        "--Left Out:email,phone",
        "/* left out: email, phone */",
        "/* left out:\n   email,\n   phone */",
        "-- left out: email\n-- left out: phone",
    ],
)
def test_the_columns_left_out_are_in_either_kind_of_comment(comment):
    query = Query(f"SELECT id\n{comment}\nFROM orders")
    assert query.left_out == {"email", "phone"}
    assert query.table == "orders"


def test_other_comments_and_texts_leave_no_column_out():
    sql = "SELECT id, '-- left out: a' AS t -- not left out: b\nFROM orders /* email */"
    assert Query(sql).left_out == set()


def test_generate_copies_the_comment_only_for_the_single_table(project, monkeypatch):
    from debussy.routing import rdbms

    looked_up = []

    def table_comment(connection, table):
        looked_up.append(table)
        return 'Paid: "${CURRENCY}"\n# in cents'

    monkeypatch.setattr(
        rdbms.find("sqlite"), "table_comment", table_comment, raising=False
    )
    (project / "composition.yaml").write_text(
        COMPOSITION.replace(
            "SELECT name FROM clients",
            "SELECT name FROM clients JOIN orders ON orders.customer = clients.name",
        )
    )
    assert schema(project, "generate")[0] == 0
    assert looked_up == ["orders"]
    orders = yaml.safe_load((project / "orders.yaml").read_text())
    assert orders["description"] == 'Paid: "{CURRENCY}" # in cents'
    clients = yaml.safe_load((project / "table_schemas/clients.yaml").read_text())
    assert "description" not in clients
    assert schema(project, "check", "--movement", "orders")[0] == 0
    assert looked_up == ["orders"]


def test_table_comments_skip_nested_queries():
    query = Query("SELECT id FROM a WHERE id IN (SELECT id FROM b)")
    assert query.table == "a"
    assert query.single_table is None
    assert Query('SELECT id FROM "a""b"').single_table == '"a""b"'


def test_generate_continues_when_one_comment_is_unavailable(
    project, monkeypatch, caplog
):
    from debussy.routing import rdbms

    def table_comment(connection, table):
        if table == "orders":
            raise PermissionError("private catalog error")
        return "One row per client"

    monkeypatch.setattr(
        rdbms.find("sqlite"), "table_comment", table_comment, raising=False
    )
    assert schema(project, "generate")[0] == 0
    orders = yaml.safe_load((project / "orders.yaml").read_text())
    clients = yaml.safe_load((project / "table_schemas/clients.yaml").read_text())
    assert "description" not in orders
    assert clients["description"] == "One row per client"
    assert "private catalog error" not in caplog.text
