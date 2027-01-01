"""The ``sql_transformation`` pipelines: their config, workflows and runs."""

import io
import re
from pathlib import Path

import pytest
import yaml

from debussy.core.config.loading import load_yaml_pipeline, python_pipeline
from debussy.core.contracts.workflow import build_workflow
from debussy.core.deprecation import DebussyDeprecationWarning
from debussy.interface.cli import main
from debussy.orchestrator.local.service import LocalWorkflowService
from debussy.pipeline.data_transformation import config as configs
from debussy.pipeline.data_transformation.movement_parameters import (
    SqlMovementParameters,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
ENVIRONMENT_FILE = REPO_ROOT / "examples/environment.yaml"
CUSTOMERS = {
    "name": "customers",
    "query": "SELECT 1 AS customer_id, 'Ana' AS name",
    "destination_table": "${DEBUSSY__TRUSTED_DATASET}.customers",
}
ORDERS = {
    "name": "customer_orders",
    "query_file": "customer_orders.sql",
    "destination_table": "${DEBUSSY__TRUSTED_DATASET}.customer_orders",
}
ORDERS_SQL = """\
SELECT customer_id, DATE '{{ ds }}' AS order_date -- the day
FROM ${DEBUSSY__TRUSTED_DATASET}.${SHOP_CUSTOMERS|customers} -- the last line
"""


@pytest.fixture
def write(tmp_path):
    def _write(*movements, **pipeline) -> Path:
        path = tmp_path / "composition.yaml"
        content = {
            "composition_type": "sql_transformation",
            "name": "shop_trusted",
            "pipeline": {"id": "shop_trusted", "start_date": "2026-01-01", **pipeline},
            "movements": list(movements),
        }
        path.write_text(yaml.safe_dump(content, sort_keys=False))
        (tmp_path / "customer_orders.sql").write_text(ORDERS_SQL)
        return path

    return _write


@pytest.fixture
def load(write):
    return lambda *args, **more: load_yaml_pipeline(
        write(*args, **more), ENVIRONMENT_FILE
    )


def _plan(loaded):
    return build_workflow(*loaded, LocalWorkflowService())


def _queries(plan) -> dict:
    return {
        task.group.parent.id.removeprefix("TransformationMovement_"): task
        for task in plan.topological_order()
        if task.spec.name == "run_query"
    }


def test_a_movement_runs_after_the_table_it_reads(load):
    plan = _plan(load(ORDERS, CUSTOMERS))
    queries = _queries(plan)
    assert list(queries) == ["customers", "customer_orders"]
    downstream = plan.downstream_of([queries["customers"].id])
    assert queries["customer_orders"].id in downstream


def test_unrelated_movements_do_not_wait_for_each_other(load):
    other = {**CUSTOMERS, "name": "other", "destination_table": "trusted.other"}
    plan = _plan(load(CUSTOMERS, other))
    first, second = _queries(plan).values()
    assert second.id not in plan.downstream_of([first.id])


def test_the_query_replaces_the_table(load):
    params = _queries(_plan(load(CUSTOMERS)))["customers"].spec.params
    assert params == {
        "sql": CUSTOMERS["query"],
        "destination_table": "my-gcp-project.debussy_trusted.customers",
        "write_mode": "truncate",
        "create_mode": "if_needed",
        "partitioning": None,
        "partition": None,
        "connection_id": "google_cloud_debussy",
    }


def test_the_query_replaces_a_partition(load):
    partitioning = {"type": "time", "field": "order_date", "granularity": "month"}
    table = {"destination_table": "shop.trusted.t", "partitioning": partitioning}
    params = _queries(_plan(load({**CUSTOMERS, **table})))["customers"].spec.params
    assert params["destination_table"] == "shop.trusted.t"
    assert params["partition"] == "{{ logical_date.strftime('%Y%m') }}"
    assert params["partitioning"]["type"] == "MONTH"
    assert params["partitioning"]["field"] == "order_date"


def test_one_workflow_per_movement_needs_independent_movements(load):
    (plan,) = _plan(load(CUSTOMERS, split_by_movement=True))
    assert plan.dag_id == "shop_trusted.customers"
    with pytest.raises(ValueError, match="split_by_movement: true is not for"):
        load(CUSTOMERS, ORDERS, split_by_movement=True)


def test_a_table_without_its_schema_gets_a_warning(load, caplog):
    load(CUSTOMERS, {**ORDERS, "query": "SELECT * FROM customers", "query_file": None})
    assert (
        "movement customer_orders names a table without its schema. If it is "
        "debussy_trusted.customers" in caplog.text
    )


@pytest.mark.parametrize(
    ("movement", "message"),
    [
        ({"query": None}, "Movement customers: give a query or a query_file"),
        ({"query_file": "a.sql"}, "give a query or a query_file"),
        ({"query": None, "query_file": "no.sql"}, "cannot read query_file .*no.sql"),
        ({"write_mode": "append"}, "Movement customers: unknown keys write_mode"),
        ({"partitioning": {"type": "time"}}, "partitioning must be"),
        ({"partitioning": "DAY"}, "partitioning must be"),
        (
            {"partitioning": {"type": "time", "field": "d", "granularity": "WEEK"}},
            "with HOUR, DAY, MONTH or YEAR",
        ),
        ({"destination_table": None}, "destination_table must be"),
    ],
)
def test_a_wrong_movement_names_the_file(load, movement, message):
    with pytest.raises(ValueError, match=rf"composition\.yaml: .*{message}"):
        load({**CUSTOMERS, **movement})


def test_a_wrong_pipeline_names_the_file(load, write):
    with pytest.raises(ValueError, match="at least one table"):
        load()
    with pytest.raises(ValueError, match="must be a mapping"):
        load("customers")
    path = write(CUSTOMERS)
    path.write_text(path.read_text() + "target: x\n")
    with pytest.raises(ValueError, match=r"composition\.yaml: unknown keys target"):
        load_yaml_pipeline(path, ENVIRONMENT_FILE)


def test_a_variable_of_a_query_file_must_be_defined(load, tmp_path):
    sql = tmp_path / "other.sql"
    sql.write_text("SELECT ${NO_SUCH_SHOP_VARIABLE}")
    with pytest.raises(ValueError, match=r"other\.sql: the variable NO_SUCH"):
        load({**ORDERS, "query_file": str(sql)})


def test_a_pipeline_in_python(load):
    environment = load(CUSTOMERS)[0].environment
    config = configs.ConfigSqlTransformation(
        name="shop",
        pipeline={"dag_id": "shop"},
        environment=environment,
        movements=[SqlMovementParameters("customers", "SELECT 1 AS a", "trusted.c")],
    )
    assert list(_queries(_plan(python_pipeline(config)))) == ["customers"]


def test_the_old_name_of_the_dbt_config_warns():
    with pytest.warns(DebussyDeprecationWarning, match="use ConfigDbtTransformation"):
        old = configs.ConfigTransformComposition
    assert old is configs.ConfigDbtTransformation
    with pytest.raises(AttributeError, match="no attribute 'Nothing'"):
        _ = configs.Nothing


def test_a_run_writes_the_tables_and_again_the_same(write, tmp_path, monkeypatch):
    duckdb = pytest.importorskip("duckdb")
    warehouse = str(tmp_path / "warehouse.duckdb")
    monkeypatch.setenv("DEBUSSY__LOCAL__HOME", str(tmp_path / "home"))
    monkeypatch.setenv("DEBUSSY__NOCLOUD__WAREHOUSE", warehouse)
    by_day = {"type": "time", "field": "order_date", "granularity": "DAY"}
    path = write({**ORDERS, "partitioning": by_day}, CUSTOMERS)
    command = ["run", str(path), "--env", str(ENVIRONMENT_FILE), "-q"]
    for day in ("2026-01-01", "2026-01-02", "2026-01-02"):
        out = io.StringIO()
        assert main([*command, "--logical-date", day], out=out) == 0, out.getvalue()
    with duckdb.connect(warehouse) as connection:
        rows = connection.execute(
            "SELECT customer_id, order_date::VARCHAR FROM debussy_trusted.customer_orders "
            "ORDER BY order_date"
        ).fetchall()
        customers = connection.execute("FROM debussy_trusted.customers").fetchall()
    assert rows == [(1, "2026-01-01"), (1, "2026-01-02")]
    assert customers == [(1, "Ana")]


def test_the_raw_sample_of_the_data_vault_has_the_columns_of_the_ingestions():
    """``raw_sample.sql`` stands for the tables that three ingestions load."""
    company = Path(__file__).resolve().parents[2] / "examples/sakila_company"
    text = (
        company / "data_transformation/sakila_data_vault/raw_sample.sql"
    ).read_text()
    systems = {"mysql": "store", "postgresql": "catalog", "mssql": "crm"}
    tables = re.findall(r"TABLE debussy_raw\.(\w+) \((.*?)\n\);", text, re.DOTALL)
    assert len(tables) == 14
    for table, columns in tables:
        system = systems[table.split("_")[0]]
        folder = company / f"data_ingestion/sakila_{system}_ingestion/table_schemas"
        definition = yaml.safe_load((folder / f"{table}.yaml").read_text())
        names = re.findall(r"(?:^|,)\s*(\w+) (?=[A-Z])", columns)
        assert len(names) > 4
        assert set(names) <= {field["name"] for field in definition["fields"]}
