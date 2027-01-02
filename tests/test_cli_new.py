"""``debussy new project`` and ``debussy new pipeline``."""

import io
import json
import os
import re
import sqlite3
import subprocess
import sys

import pytest
import yaml

from debussy.application.errors import FolderInTheWay
from debussy.application.new.ingestion import partition_granularity
from debussy.core import local
from debussy.core.config.environment import ConfigEnvironment
from debussy.interface import cli

WAREHOUSE = ".debussy/local/data/warehouse.duckdb"
DAY = ("--logical-date", "2026-01-01", "--data-interval-end", "2026-01-02")
SOURCE = """
CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT NOT NULL,
  total DECIMAL(10, 2), created_at TIMESTAMP, "Updated_At" TIMESTAMP);
CREATE TABLE countries (code TEXT PRIMARY KEY, "order" INTEGER);
INSERT INTO orders VALUES
  (1, 'ana', 10.5, '2026-01-01 08:00:00', '2026-01-01 10:00:00'),
  (2, 'bia', 20, '2026-01-01 08:00:00', '2026-01-02 09:00:00');
INSERT INTO countries VALUES ('BR', 1), ('PT', 2);
"""


def run(*argv, answers=None):
    """Run a command; ``answers`` are typed one by one, then the input ends."""
    out = io.StringIO()
    if answers is None:
        return cli.main(list(argv), out=out), out.getvalue()
    replies = iter(answers)

    def ask(prompt):
        try:
            return next(replies)
        except StopIteration:
            raise EOFError from None

    args = cli.make_parser().parse_args(list(argv))
    code = cli.new.cmd_new(args, out, ask_input=ask)
    assert not list(replies), "answers left"
    return code, out.getvalue()


@pytest.fixture
def folder(tmp_path, monkeypatch):
    """An empty folder with no settings of the machine."""
    for name in (local.LOCAL_HOME_VARIABLE, local.ENVIRONMENT_FILE_VARIABLE):
        monkeypatch.delenv(name, raising=False)
    for name in ("DEBUSSY__NOCLOUD__STORAGE_ROOT", "DEBUSSY__NOCLOUD__WAREHOUSE"):
        monkeypatch.setenv(name, "")  # restored after
    monkeypatch.chdir(tmp_path)
    return tmp_path.resolve()


@pytest.fixture
def project(folder, monkeypatch):
    connection = sqlite3.connect(folder / "shop.db")
    connection.executescript(SOURCE)
    connection.close()
    for name in ("shop", "crm"):
        monkeypatch.setenv(
            f"DEBUSSY__CONNECTION__{name.upper()}_DB",
            json.dumps({"type": "sqlite", "path": str(folder / f"{name}.db")}),
        )
    run("new", "project", "shop", "--no-input", "--set", "platform=none")
    monkeypatch.chdir(folder / "shop")
    return folder / "shop"


def composition(project, name):
    return yaml.safe_load((project / f"pipelines/{name}/composition.yaml").read_text())


def test_a_new_project(folder):
    code, out = run(
        *("new", "project", "shop", "--no-input"),
        *("--set", "platform=none", "--set", "airflow=yes"),
    )
    assert code == 0
    root = folder / "shop"
    files = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}
    assert files == {
        "environment.yaml",
        "dags/debussy_dags.py",
        ".gitignore",
        "README.md",
    }
    assert (root / "pipelines").is_dir()
    assert (root / ".gitignore").read_text() == ".debussy/\n"
    assert ConfigEnvironment.load_from_file(str(root / "environment.yaml"))
    assert "cd shop" in out
    compile((root / "dags/debussy_dags.py").read_text(), "dags", "exec")


def test_a_new_project_asks_its_name_and_the_environment(folder):
    # The name, the folder and the platform; Enter to the rest.
    run("new", "project", answers=["shop", "", "", "none"])
    assert not (folder / "shop/dags").exists()
    environment = yaml.safe_load((folder / "shop/environment.yaml").read_text())
    assert environment["warehouse"] == {"type": "duckdb"}


def test_a_folder_with_files_needs_force_and_keeps_them(folder, capsys):
    (folder / "README.md").write_text("mine")
    (folder / ".gitignore").write_text("*.pyc")
    assert run("new", "project", ".", "--no-input")[0] == 2
    assert "--force" in capsys.readouterr().err
    assert not (folder / "environment.yaml").exists()
    assert run("new", "project", ".", "--no-input", "--force")[0] == 0
    assert (folder / "README.md").read_text() == "mine"
    assert (folder / ".gitignore").read_text() == "*.pyc\n.debussy/\n"


def environment_named(folder, name="environment.yaml", value="staging"):
    """An environment file, as ``debussy init`` writes it."""
    file = folder / name
    assert run("init", str(file), "--no-input", "--set", "platform=none")[0] == 0
    file.write_text(re.sub("(?m)^name: .*", f"name: {value}", file.read_text()))
    return file


def test_a_new_project_uses_the_environment_that_is_there(folder):
    """After ``debussy init``, in the same folder."""
    file = environment_named(folder, "environment.yml")
    before = file.read_text()
    questions = []

    def ask(text):
        questions.append(text)
        return "yes" if "Airflow" in text else ""

    args = cli.make_parser().parse_args(["new", "project"])
    assert cli.new.cmd_new(args, io.StringIO(), ask) == 0
    assert questions == [
        "Folder [.]: ",
        "Use the environment staging of environment.yml (yes/no) [yes]: ",
        "Run the pipelines on Airflow (yes/no) [no]: ",
    ]
    assert file.read_text() == before
    assert not (folder / "environment.yaml").exists()
    assert (folder / "pipelines").is_dir()
    assert '"environment.yml"' in (folder / "dags/debussy_dags.py").read_text()
    assert "`environment.yml`" in (folder / "README.md").read_text()


def test_a_project_in_another_folder_gets_a_copy_of_the_environment(folder):
    file = environment_named(folder)
    assert run("new", "project", "shop", "--no-input")[0] == 0
    assert (folder / "shop/environment.yaml").read_text() == file.read_text()


@pytest.mark.parametrize(
    ("argv", "answers"),
    [
        (("shop",), ["no", "", "none"]),
        (("shop", "--no-input", "--set", "platform=none"), None),
    ],
)
def test_a_new_project_with_an_environment_of_its_own(folder, argv, answers):
    environment_named(folder)
    assert run("new", "project", *argv, answers=answers)[0] == 0
    written = yaml.safe_load((folder / "shop/environment.yaml").read_text())
    assert written["name"] != "staging"


def test_an_environment_that_is_not_used_is_not_lost(folder):
    file = environment_named(folder)
    before = file.read_text()
    with pytest.raises(FolderInTheWay, match=r"has an environment\.yaml"):
        run("new", "project", ".", answers=["no"])
    assert file.read_text() == before
    assert not (folder / "pipelines").exists()


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (("--no-input",), "debussy new project <folder>"),
        (("shop", "--no-input", "--set", "airflow=maybe"), "airflow: 'maybe'"),
        (("shop", "--no-input", "--set", "color=red"), "There is no question color"),
    ],
)
def test_a_project_that_cannot_be_created(folder, capsys, argv, message):
    assert run("new", "project", *argv)[0] == 2
    assert message in capsys.readouterr().err
    assert not (folder / "shop").exists()


def test_from_nothing_to_a_run(project, monkeypatch):
    """A new ingestion validates, runs, and matches the source, from any folder."""
    duckdb = pytest.importorskip("duckdb")
    monkeypatch.chdir(project / "pipelines")
    code, out = run(
        *("new", "pipeline", "shop-orders", "--no-input"),
        *("--source", "shop_db", "--start-date", "2026-01-01"),
    )
    assert code == 0
    assert "debussy run shop-orders/composition.yaml --logical-date 2026-01-01" in out
    written = composition(project, "shop-orders")
    assert written["name"] == "shop_orders"
    countries, orders = written["movements"]
    assert "WHERE" not in countries["extraction_query"]
    assert '"order"' in countries["extraction_query"]
    assert (
        "_load_flag=full" in countries["data_partitioning"]["storage_partition_schema"]
    )
    assert (
        "WHERE \"Updated_At\" >= '{{ ${SHOP_ORDERS_WINDOW_START} }}'"
        in (orders["extraction_query"])
    )
    pipeline = "shop-orders/composition.yaml"
    assert run("validate", pipeline)[0] == 0
    assert run("run", pipeline, "-q", *DAY)[0] == 0
    assert run("schema", "check", pipeline)[0] == 0

    # In the project root, not in the current folder.
    assert not (project / "pipelines/.debussy").exists()
    with duckdb.connect(str(project / WAREHOUSE)) as found:
        rows = found.sql("SELECT id, customer FROM debussy_raw.sqlite_shop_orders")
        assert rows.fetchall() == [(1, "ana")]


def test_a_pipeline_from_the_answers(project):
    run(
        *("new", "pipeline", "sales"),
        # The type, the connection, an unknown table, the first one, a full load.
        answers=["rdbms_ingestion", "shop_db", "nope", "2", "nope", "full"],
    )
    movements = composition(project, "sales")["movements"]
    assert [movement["name"] for movement in movements] == ["orders"]
    assert "WHERE" not in movements[0]["extraction_query"]


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (("1st",), "is not a pipeline id"),
        (("../x",), "is not a pipeline id"),
        (("x", "--type", "warehouse_ingestion"), "comes in a later release"),
        (("x", "--type", "nope"), "--type 'nope' is not one of"),
        (("x", "--schedule", "every day"), "is not a cron expression"),
        (("x",), "give it with --source"),
        (("x", "--source", "other"), "DEBUSSY__CONNECTION__OTHER"),
        (
            ("x", "--source", "shop_db", "--tables", "nope"),
            "Cannot read the table nope",
        ),
        (("x", "--source", "untyped"), 'has no "type"'),
        (("x", "--source", "wrong"), "No database 'oracle'"),
        (
            ("x", "--type", "reverse_etl_warehouse_to_rdbms"),
            "Name the movements with --movement",
        ),
    ],
)
def test_a_pipeline_that_cannot_be_created(project, capsys, monkeypatch, argv, message):
    monkeypatch.setenv("DEBUSSY__CONNECTION__UNTYPED", '{"host": "h"}')
    monkeypatch.setenv("DEBUSSY__CONNECTION__WRONG", '{"url": "oracle://u:p@h/d"}')
    assert run("new", "pipeline", *argv, "--no-input")[0] == 2
    assert message in capsys.readouterr().err
    assert list((project / "pipelines").iterdir()) == []


def test_an_error_shows_nothing_of_the_connection(project, capsys, monkeypatch):
    pytest.importorskip("psycopg")
    settings = {
        "type": "postgresql",
        "host": "127.0.0.1",
        "port": 1,
        "user": "someuser",
        "password": "somepassword",
        "database": "d",
    }
    monkeypatch.setenv("DEBUSSY__CONNECTION__PG", json.dumps(settings))
    assert run("new", "pipeline", "x", "--no-input", "--source", "pg")[0] == 2
    error = capsys.readouterr().err
    assert "Cannot connect to the source" in error
    for secret in ("127.0.0.1", "someuser", "somepassword"):
        assert secret not in error


def test_an_existing_pipeline_needs_force(project, capsys):
    argv = ("new", "pipeline", "x", "--no-input", "--source", "shop_db")
    assert run(*argv)[0] == 0
    assert run(*argv)[0] == 2
    assert "pass --force" in capsys.readouterr().err
    assert run(*argv, "--force")[0] == 0


def test_a_pipeline_needs_a_project(folder, capsys):
    assert run("new", "pipeline", "x", "--no-input")[0] == 2
    assert "debussy new project creates one" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("schedule", "expected", "warns"),
    [
        (None, "DAY", False),
        ("@daily", "DAY", False),
        ("@hourly", "HOUR", False),
        ("30 2 * * 1", "DAY", False),
        ("0 */6 * * *", "HOUR", False),
        ("*/15 * * * *", "HOUR", True),
    ],
)
def test_the_partitions_follow_the_schedule(schedule, expected, warns):
    warnings = []
    assert partition_granularity(schedule, warnings.append) == expected
    assert ("more than once an hour" in "".join(warnings)) is warns


def test_an_hourly_ingestion_has_hourly_partitions(project):
    run(
        *("new", "pipeline", "x", "--no-input", "--source", "shop_db"),
        *("--tables", "orders", "--schedule", "@hourly"),
    )
    partitioning = composition(project, "x")["movements"][0]["data_partitioning"]
    assert "%Y%m%d%H" in partitioning["destination_partition"]
    definition = project / "pipelines/x/table_schemas/orders.yaml"
    assert (
        yaml.safe_load(definition.read_text())["partitioning"]["granularity"] == "HOUR"
    )


def test_a_reverse_etl_to_a_database_runs_twice_with_the_same_rows(project):
    duckdb = pytest.importorskip("duckdb")

    code, out = run(
        *("new", "pipeline", "back", "--no-input", "--start-date", "2026-01-01"),
        *("--type", "reverse_etl_warehouse_to_rdbms"),
        *("--destination-type", "sqlite", "--connection", "crm_db"),
        *("--movement", "people", "--destination", "sales.people"),
        *("--query", "SELECT 1 AS id, 'ana' AS name -- one;"),
        *("--movement", "all", "--destination", "sales.everyone", "--table", "s.t"),
    )
    assert code == 0
    assert "is not set" not in out
    people, everyone = composition(project, "back")["movements"]
    assert people["destination_uri"] == "sales.people"
    assert "SELECT * FROM s.t" in everyone["reverse_etl_query"]
    file = project / "pipelines/back/composition.yaml"
    file.write_text(file.read_text().replace("SELECT * FROM s.t", "SELECT 2 AS id"))
    # With a primary key, a second run updates the rows.
    sales = sqlite3.connect(project.parent / "sales.db")
    sales.executescript(
        "CREATE TABLE people"
        " (id INTEGER PRIMARY KEY, name TEXT, execution_date TEXT, load_ts TEXT)"
    )
    sales.close()
    for _ in range(2):
        assert run("run", str(file), "-q", "--logical-date", "2026-01-01")[0] == 0
    with duckdb.connect(str(project / WAREHOUSE)) as found:
        kept = found.sql("SELECT id, name FROM debussy_reverse_etl.back_people")
        assert kept.fetchall() == [(1, "ana")]
    # SQLite's schemas are files, next to the connection's.
    sent = sqlite3.connect(project.parent / "sales.db")
    assert sent.execute("SELECT id, name FROM people").fetchall() == [(1, "ana")]


def test_a_reverse_etl_to_a_storage_from_the_answers(project):
    code, out = run(
        *("new", "pipeline", "export"),
        answers=[
            "reverse_etl_warehouse_to_storage",
            *("people", ""),
            "refined.people",
            *("sftp", "/upload", "partner_sftp"),
            *("CSV", "|"),
        ],
    )
    assert code == 0
    assert "DEBUSSY__CONNECTION__PARTNER_SFTP" in out
    (movement,) = composition(project, "export")["movements"]
    assert movement["output_config"] == {
        "format": "CSV",
        "file_name": "people_{{ ds_nodash }}.csv",
        "field_delimiter": "|",
    }
    assert movement["destination_uri"] == "/upload"
    assert run("validate", "pipelines/export/composition.yaml")[0] == 0


def test_a_reverse_etl_reads_a_query_file_and_names_a_movement_once(project, capsys):
    (project / "people.sql").write_text("SELECT id\nFROM refined.people;\n")
    argv = (
        *("new", "pipeline", "export", "--no-input"),
        *("--type", "reverse_etl_warehouse_to_storage", "--destination-type", "local"),
        *("--destination", "out", "--query-file", "people.sql"),
    )
    assert run(*argv, "--movement", "people", "--movement", "People")[0] == 2
    assert "More than one movement is named people" in capsys.readouterr().err
    assert run(*argv, "--movement", "people")[0] == 0
    (movement,) = composition(project, "export")["movements"]
    query = movement["reverse_etl_query"]
    assert "FROM refined.people" in query
    assert ";" not in query


def test_a_database_takes_no_file_format(project, capsys):
    argv = (
        *("new", "pipeline", "x", "--no-input", "--movement", "m", "--table", "t"),
        *("--type", "reverse_etl_warehouse_to_rdbms", "--destination-type", "sqlite"),
        *("--destination", "main.t", "--connection", "crm_db", "--format", "CSV"),
    )
    assert run(*argv)[0] == 2
    assert "--format is for a reverse ETL to a storage" in capsys.readouterr().err


def test_a_source_known_by_its_url_or_the_answers(project, monkeypatch):
    path = project.parent / "shop.db"
    monkeypatch.setenv(
        "DEBUSSY__CONNECTION__BY_URL", json.dumps({"url": f"sqlite:///{path}"})
    )
    monkeypatch.setenv("DEBUSSY__CONNECTION__UNTYPED", json.dumps({"path": str(path)}))
    tables = ("--tables", "countries")
    source = ("--source", "by_url")
    assert run("new", "pipeline", "url", "--no-input", *source, *tables)[0] == 0
    code, _ = run(
        *("new", "pipeline", "asked", "--type", "rdbms_ingestion"),
        *("--source", "untyped", *tables),
        answers=["sqlite"],
    )
    assert code == 0
    for name in ("url", "asked"):
        source = composition(project, name)["source"]
        assert (source["type"], source["name"]) == ("sqlite", "shop")


def test_a_source_without_tables(project, capsys, monkeypatch):
    path = project.parent / "empty.db"
    sqlite3.connect(path).close()
    monkeypatch.setenv(
        "DEBUSSY__CONNECTION__EMPTY", json.dumps({"type": "sqlite", "path": str(path)})
    )
    assert run("new", "pipeline", "x", "--no-input", "--source", "empty")[0] == 2
    assert "The source has no table there" in capsys.readouterr().err


def test_a_start_date_that_is_not_a_date(project, capsys):
    with pytest.raises(SystemExit):
        run("new", "pipeline", "x", "--start-date", "tomorrow")
    assert "'tomorrow' is not a date" in capsys.readouterr().err


def test_a_local_file_destination_gets_a_name(project):
    pytest.importorskip("duckdb")
    run(
        *("new", "pipeline", "export", "--no-input"),
        *("--type", "reverse_etl_warehouse_to_storage", "--movement", "people"),
        *("--query", "SELECT 1 AS id", "--destination-type", "local"),
        *("--destination", str(project / "out"), "--format", "parquet"),
        *("--start-date", "2026-01-01"),
    )
    pipeline = "pipelines/export/composition.yaml"
    assert run("run", pipeline, "-q", "--logical-date", "2026-01-01")[0] == 0
    assert (project / "out/people_20260101.parquet").is_file()


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (("--query", "SELECT 1", "--table", "t"), "only one of --query, --table"),
        (("--table", "t", "--destination-type", "tape"), "'tape' is not one of"),
        (("--table", "t"), "give it with --destination-type"),
        (
            ("--table", "t", "--destination-type", "sftp", "--destination", "/x"),
            "give it with --connection",
        ),
        (("--query-file", os.devnull), "m: the query is empty"),
        (
            (
                *("--table", "t", "--destination-type", "local"),
                *("--destination", "out", "--format", "xml"),
            ),
            "'xml' is not one of CSV, PARQUET",
        ),
    ],
)
def test_a_reverse_etl_with_wrong_options(project, capsys, argv, message):
    kind = ("--type", "reverse_etl_warehouse_to_storage", "--movement", "m")
    assert run("new", "pipeline", "x", "--no-input", *kind, *argv)[0] == 2
    assert message in capsys.readouterr().err


@pytest.mark.parametrize(
    ("warehouse", "table", "date"),
    [
        (
            "bigquery",
            "`{reverse_etl_table_uri}`",
            "TIMESTAMP('{{{{ logical_date }}}}')",
        ),
        (
            "actian",
            "${DEBUSSY__REVERSE_ETL_DATASET}.x_m",
            "CAST('{{{{ logical_date }}}}' AS TIMESTAMP)",
        ),
    ],
)
def test_the_queries_are_in_the_warehouse_s_sql(
    folder, monkeypatch, warehouse, table, date
):
    monkeypatch.setenv(
        "DEBUSSY__CONNECTION__SHOP_DB",
        json.dumps({"type": "sqlite", "path": str(folder / "shop.db")}),
    )
    sqlite3.connect(folder / "shop.db").executescript(SOURCE)
    settings = ("--set", f"warehouse={warehouse}")
    run("new", "project", "p", "--no-input", *settings)
    monkeypatch.chdir(folder / "p")
    run(
        *("new", "pipeline", "x", "--type", "reverse_etl_warehouse_to_rdbms"),
        *("--no-input", "--movement", "m", "--table", "t", "--connection", "c"),
        *("--destination-type", "mysql", "--destination", "d.t"),
    )
    query = composition(folder / "p", "x")["movements"][0]["extraction_query_from_temp"]
    assert f"FROM {table}\n" in query
    assert f"WHERE execution_date = {date}" in query
    run("new", "pipeline", "y", "--no-input", "--source", "shop_db")
    movement = composition(folder / "p", "y")["movements"][0]
    folders = movement["data_partitioning"]["storage_partition_schema"]
    assert ("%Y-%m-%dT%H-%M-%S" in folders) is (warehouse == "actian")


def test_the_dags_file_loads_the_project(project, tmp_path):
    pytest.importorskip("airflow")
    run("new", "project", str(tmp_path / "p"), "--no-input", "--set", "airflow=yes")
    code = (
        "import runpy, sys; "
        "dags = runpy.run_path(sys.argv[1]); print('load_dags' in dags)"
    )
    done = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path / "p/dags/debussy_dags.py")],
        capture_output=True,
        text=True,
        env={**os.environ, "AIRFLOW_HOME": str(tmp_path / "airflow")},
        check=False,
    )
    assert done.stdout.strip().endswith("True"), done.stderr


def test_new_pipeline_copies_the_table_comment(project, monkeypatch):
    from debussy.routing import rdbms

    def table_comment(connection, table):
        assert table == "orders"
        return "Paid orders"

    monkeypatch.setattr(
        rdbms.find("sqlite"), "table_comment", table_comment, raising=False
    )
    code, _ = run(
        "new",
        "pipeline",
        "sales",
        "--no-input",
        "--source",
        "shop_db",
        "--tables",
        "orders",
    )
    assert code == 0
    file = project / "pipelines/sales/table_schemas/orders.yaml"
    assert yaml.safe_load(file.read_text())["description"] == "Paid orders"
