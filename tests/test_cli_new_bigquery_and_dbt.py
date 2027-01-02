"""``debussy new pipeline`` for a ``bigquery_ingestion`` and a ``dbt_transformation``."""

from types import SimpleNamespace

import pytest
import yaml

from debussy.provider.cloud.gcp import bigquery as gcp_bigquery
from debussy.provider.cloud.gcp.bigquery import warehouse
from tests.test_cli_new import composition, folder, project, run  # noqa: F401

INGESTION = ("--type", "bigquery_ingestion", "--no-input")
DBT = ("--type", "dbt_transformation", "--no-input")
ORDERS = [
    {"name": "id", "type": "INTEGER", "mode": "REQUIRED"},
    {"name": "total", "type": "NUMERIC", "precision": "10", "scale": "2"},
    {"name": "price", "type": "NUMERIC"},
    {"name": "tags", "type": "STRING", "mode": "REPEATED"},
    {"name": "shape", "type": "GEOGRAPHY", "description": "where"},
    {
        "name": "buyer",
        "type": "RECORD",
        "fields": [{"name": "name", "type": "STRING"}],
    },
    {"name": "updated_at", "type": "TIMESTAMP"},
]


@pytest.fixture
def cloud(folder, monkeypatch):  # noqa: F811
    """A project on BigQuery."""
    code, _ = run(
        *("new", "project", "cloud", "--no-input", "--set", "platform=gcp"),
        *("--set", "project=some-project"),
    )
    assert code == 0
    monkeypatch.chdir(folder / "cloud")
    return folder / "cloud"


@pytest.fixture
def jobs(monkeypatch):
    """The dry runs asked of a BigQuery whose every query has the columns ``ORDERS``."""
    asked = []

    class Client:
        def create_job(self, configuration):
            asked.append(configuration)
            schema = [SimpleNamespace(to_api_repr=lambda c=c: c) for c in ORDERS]
            return SimpleNamespace(schema=schema)

    def client(connection_id=None):
        asked.append(connection_id)
        return Client()

    monkeypatch.setattr(gcp_bigquery, "bigquery_client", client)
    return asked


def definition(root, name, table):
    file = root / f"pipelines/{name}/table_schemas/{table}.yaml"
    return yaml.safe_load(file.read_text())


def test_a_bigquery_ingestion_reads_the_columns_and_validates(cloud, jobs):
    code, _ = run(
        *("new", "pipeline", "sales", *INGESTION),
        *("--movement", "orders", "--table", "shop.orders"),
        *("--movement", "one", "--query", "SELECT 1 AS id;"),
    )
    assert code == 0
    connection, job = jobs[:2]
    assert connection == "google_cloud_debussy"
    assert job["dryRun"] is True
    assert job["query"]["query"] == "SELECT * FROM `shop.orders`"

    written = composition(cloud, "sales")
    assert written["source"] == {"type": "bigquery", "name": "sales"}
    orders, one = written["movements"]
    assert (
        "WHERE `updated_at` >= '{{ ${SALES_WINDOW_START} }}'"
        in (orders["extraction_query"])
    )
    assert "_load_flag=incr" in orders["data_partitioning"]["storage_partition_schema"]
    # The query is the user's: it is loaded whole, as it is.
    assert one["extraction_query"] == "SELECT 1 AS id"
    assert "_load_flag=full" in one["data_partitioning"]["storage_partition_schema"]

    fields = {
        item["name"]: item for item in definition(cloud, "sales", "orders")["fields"]
    }
    assert fields["id"]["constraint"] == "REQUIRED"
    assert fields["shape"]["description"] == "where"
    assert {name: fields[name]["data_type"] for name in list(fields)[:7]} == {
        "id": "BIGINT",
        "total": "DECIMAL(10, 2)",
        "price": "NUMERIC(38, 9)",
        "tags": "VARCHAR ARRAY",
        "shape": "GEOGRAPHY",
        "buyer": "ROW(name VARCHAR)",
        "updated_at": "TIMESTAMP WITH TIME ZONE",
    }
    assert run("validate", "pipelines/sales/composition.yaml")[0] == 0


def test_the_columns_given_are_not_read(cloud, jobs):
    code, _ = run(
        *("new", "pipeline", "sales", *INGESTION, "--connection", "other"),
        *("--movement", "orders", "--table", "`shop.orders`"),
        *("--columns", "id bigint, name varchar(10)"),
    )
    assert code == 0
    assert jobs == []
    (orders,) = composition(cloud, "sales")["movements"]
    assert orders["extract_connection_id"] == "other"
    assert orders["extraction_query"].endswith("FROM `shop.orders`")
    assert run("validate", "pipelines/sales/composition.yaml")[0] == 0


def test_a_bigquery_ingestion_from_the_answers(cloud, jobs):
    run(
        *("new", "pipeline", "sales"),
        # The type, two movements, a table and its full load, a query.
        answers=[
            *("bigquery_ingestion", "orders", "one", ""),
            *("shop.orders", "full", "SELECT 1 AS id"),
        ],
    )
    orders, one = composition(cloud, "sales")["movements"]
    assert "WHERE" not in orders["extraction_query"]
    assert one["name"] == "one"


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        ((), "Name the movements with --movement"),
        (("--movement", "a"), "give it with --query, --query-file or --table"),
        (("--movement", "a", "--rows", "1"), "--rows is not for bigquery_ingestion"),
        (
            ("--movement", "a", "--table", "s.t", "--movement", "A", "--table", "s.t"),
            "More than one movement is named a",
        ),
        (
            (
                *("--movement", "a", "--table", "s.t", "--connection", "x"),
                *("--movement", "b", "--table", "s.t", "--connection", "y"),
            ),
            "One connection reads BigQuery, not x, y",
        ),
    ],
)
def test_a_bigquery_ingestion_that_cannot_be_created(
    cloud, jobs, capsys, argv, message
):
    assert run("new", "pipeline", "x", *INGESTION, *argv)[0] == 2
    assert message in capsys.readouterr().err
    assert list((cloud / "pipelines").iterdir()) == []


def test_an_error_of_bigquery_names_the_movement(cloud, monkeypatch, capsys):
    def fail(query, connection_id):
        raise RuntimeError("no such table")

    monkeypatch.setattr(warehouse, "describe", fail)
    argv = ("new", "pipeline", "x", *INGESTION, "--movement", "a", "--table", "s.t")
    assert run(*argv)[0] == 2
    assert (
        "cannot say the columns, which --columns gives too: no such table"
        in capsys.readouterr().err
    )


def test_a_query_without_columns_is_refused(monkeypatch):
    client = SimpleNamespace(create_job=lambda _: SimpleNamespace(schema=None))
    monkeypatch.setattr(gcp_bigquery, "bigquery_client", lambda _: client)
    with pytest.raises(ValueError, match="no columns"):
        warehouse.describe("DROP TABLE x")


def test_a_bigquery_ingestion_is_for_bigquery(project, capsys):  # noqa: F811
    argv = ("new", "pipeline", "x", *INGESTION, "--movement", "a", "--table", "s.t")
    assert run(*argv)[0] == 2
    assert "warehouse is duckdb" in capsys.readouterr().err


@pytest.fixture
def models(project):  # noqa: F811
    """A dbt project in the Debussy one."""
    found = project / "dbt/shop"
    found.mkdir(parents=True)
    (found / "dbt_project.yml").write_text("name: shop_models\n")
    return found


def test_a_dbt_transformation_has_the_name_of_its_project(project, models):  # noqa: F811
    (models / "profiles.yml").write_text("shop: {}\n")
    code, out = run(
        *("new", "pipeline", "marts", *DBT, "--dbt-project", "dbt/shop"),
        *("--target", "dev", "--select", "tag:daily"),
    )
    assert code == 0
    assert "~/.dbt" not in out
    (movement,) = composition(project, "marts")["movements"]
    shown = "${DEBUSSY__PIPELINE_FOLDER}/../../dbt/shop"
    assert movement == {
        "name": "shop_models",
        "dbt_run_parameters": {
            "dir": shown,
            "profiles_dir": shown,
            "target": "dev",
            "select": "tag:daily",
        },
    }
    assert run("validate", "pipelines/marts/composition.yaml")[0] == 0


def test_a_dbt_project_out_of_the_debussy_one(project, tmp_path):  # noqa: F811
    outside, profiles = tmp_path / "other", tmp_path / "profiles"
    for path in (outside, profiles):
        path.mkdir()
    (outside / "dbt_project.yml").write_text("version: 2\n")
    (profiles / "profiles.yml").write_text("{}\n")
    code, out = run(
        *("new", "pipeline", "marts", "--type", "dbt_transformation"),
        answers=[str(outside)],
    )
    assert code == 0
    assert "~/.dbt" in out
    (movement,) = composition(project, "marts")["movements"]
    assert movement["name"] == "other"
    assert movement["dbt_run_parameters"] == {"dir": outside.resolve().as_posix()}

    run(
        *("new", "pipeline", "two", *DBT, "--dbt-project", str(outside)),
        *("--movement", "first", "--profiles-dir", str(profiles)),
        *("--movement", "second", "--select", "x"),
    )
    first, second = composition(project, "two")["movements"]
    assert first["dbt_run_parameters"]["profiles_dir"] == (
        profiles.resolve().as_posix()
    )
    assert second["dbt_run_parameters"]["select"] == "x"


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        ((), "give it with --dbt-project"),
        (("--dbt-project", "pipelines"), "has no dbt_project.yml"),
        (("--dbt-project", "dbt/shop", "--profiles-dir", "."), ". has no profiles.yml"),
        (("--dbt-project", "dbt/broken"), "Cannot read"),
        (("--movement", "a", "--query", "x"), "--query is not for dbt_transformation"),
    ],
)
def test_a_dbt_transformation_that_cannot_be_created(
    project,  # noqa: F811
    models,
    capsys,
    argv,
    message,
):
    broken = models.parent / "broken"
    broken.mkdir()
    (broken / "dbt_project.yml").write_text("name: [")
    assert run("new", "pipeline", "x", *DBT, *argv)[0] == 2
    assert message in capsys.readouterr().err
