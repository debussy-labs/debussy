"""The end-to-end matrix script (``tests/e2e/matrix.py``): its cases, its
filters, and the pipelines it writes, which must plan with the CLI. The
script itself runs against real databases, by hand."""

import io
import json

import pytest
import yaml

from debussy.interface import cli
from tests.e2e import matrix


@pytest.fixture
def settings(tmp_path):
    config = tmp_path / "e2e.toml"
    config.write_text(
        f"home = '{tmp_path}/home'\nvenv_local = '{tmp_path}/venv'\n"
        "[sources.ingres]\n"
        'connection_variable = "E2E_TEST_INGRES"\n'
        "[warehouses.duckdb]\n"
    )
    return matrix.Settings.load(config)


def test_every_combination_is_a_case():
    cases = matrix.all_cases()
    assert len(cases) == 2 * 3 * 2 * 2 + 3 * 2 * 2 + 3 * 2 + 2 + 2
    assert len({case.id for case in cases}) == len(cases)
    assert matrix.Case("ingestion", "actian", "spark", "airflow", "ingres").id == (
        "e2e_airflow_spark_ingestion_ingres_actian"
    )
    assert matrix.Case("reverse_etl", "duckdb", "pandas", "local").id == (
        "e2e_local_pandas_reverse_etl_duckdb_sqlite"
    )
    assert matrix.Case("data_generation", "duckdb", "pandas", "airflow").id == (
        "e2e_airflow_pandas_data_generation_sqlite"
    )
    assert matrix.Case("sql_transformation", "actian", "pandas", "local").id == (
        "e2e_local_pandas_sql_transformation_actian"
    )
    # Local first, then Airflow; in each, pandas then Spark; ingestions first.
    assert [case.id for case in cases[:7]] == [
        "e2e_local_pandas_ingestion_sqlite_duckdb",
        "e2e_local_pandas_ingestion_sqlite_bigquery",
        "e2e_local_pandas_ingestion_sqlite_actian",
        "e2e_local_pandas_ingestion_ingres_duckdb",
        "e2e_local_pandas_ingestion_ingres_bigquery",
        "e2e_local_pandas_ingestion_ingres_actian",
        "e2e_local_pandas_reverse_etl_duckdb_sqlite",
    ]
    assert cases[-1].id == "e2e_airflow_spark_reverse_etl_actian_sqlite"


def test_a_filter_adds_the_ingestion_a_reverse_etl_reads():
    chosen = matrix.select(
        matrix.all_cases(), matrix.parse_filter("flow=reverse_etl,warehouse=actian")
    )
    assert [case.id for case in chosen][0] == (
        "e2e_local_pandas_ingestion_sqlite_actian"
    )
    assert len(chosen) == 8
    # Each reverse ETL reads the ingestion of its own engine and orchestrator.
    spark = matrix.select(
        matrix.all_cases(),
        matrix.parse_filter("warehouse=actian,orchestrator=airflow,engine=spark"),
    )
    assert {(case.engine, case.orchestrator) for case in spark} == {
        ("spark", "airflow")
    }
    only_sources = matrix.select(
        matrix.all_cases(), matrix.parse_filter("source=ingres,engine=spark+pandas")
    )
    assert {case.flow for case in only_sources} == {"ingestion"}
    with pytest.raises(SystemExit, match="axes"):
        matrix.parse_filter("database=ingres")


def test_cases_are_skipped_with_a_reason(settings, monkeypatch):
    monkeypatch.delenv("E2E_TEST_INGRES", raising=False)
    ingres = matrix.Case("ingestion", "duckdb", "pandas", "local", "ingres")
    assert matrix.skip_reason(ingres, settings) == "not set: E2E_TEST_INGRES"
    bigquery = matrix.Case("ingestion", "bigquery", "pandas", "local")
    assert "bigquery not in the settings file" in matrix.skip_reason(bigquery, settings)
    airflow = matrix.Case("ingestion", "duckdb", "pandas", "airflow")
    assert (
        matrix.skip_reason(airflow, settings) == "no venv_airflow in the settings file"
    )
    monkeypatch.setenv("E2E_TEST_INGRES", "{}")
    assert matrix.skip_reason(ingres, settings) is None


@pytest.mark.parametrize(
    "case",
    [
        matrix.Case("ingestion", "duckdb", engine, "local", source)
        for source in matrix.SOURCES
        for engine in matrix.ENGINES
    ]
    + [
        matrix.Case("reverse_etl", warehouse, engine, "local")
        for warehouse in matrix.WAREHOUSES
        for engine in matrix.ENGINES
    ]
    + [
        matrix.Case("sql_transformation", warehouse, "pandas", "local")
        for warehouse in matrix.WAREHOUSES
    ]
    + [
        matrix.Case("data_vault", "duckdb", "pandas", "local"),
        matrix.Case("data_generation", "duckdb", "pandas", "local"),
    ],
    ids=lambda case: case.id,
)
def test_the_pipelines_plan(case, settings, monkeypatch):
    """Each written pipeline is valid: ``debussy plan`` builds it."""
    monkeypatch.setenv("E2E_TEST_INGRES", "{}")
    for path in matrix.write_pipelines(case, settings):
        out = io.StringIO()
        command = ["plan", str(path), "--env", "examples/environment.yaml"]
        assert cli.main(command, out=out) == cli.EXIT_OK, out.getvalue()
        assert case.id in out.getvalue()


def test_the_commands_of_a_case(settings):
    local = matrix.steps(matrix.Case("ingestion", "duckdb", "spark", "local"), settings)
    assert len(local) == 1
    assert "--storage-root" in local[0].command
    assert local[0].command[-4:-2] == ["--storage-root", str(settings.storage_root)]
    assert matrix.SQLITE_SOURCE_VARIABLE in local[0].variables
    settings.venv_airflow = settings.venv_local
    airflow = matrix.steps(
        matrix.Case("reverse_etl", "duckdb", "pandas", "airflow"), settings
    )
    # A reverse ETL runs twice.
    assert [step.command[1:3] for step in airflow] == [
        ["dags", "reserialize"],
        ["dags", "test"],
        ["dags", "test"],
    ]
    assert airflow[1].command[-1] == matrix.REVERSE_ETL_DATE
    assert airflow[1].variables["DEBUSSY_TEST_PIPELINES"] == (
        "tests/e2e/e2e_airflow_pandas_reverse_etl_duckdb_sqlite"
    )


def test_a_sql_transformation_runs_from_the_source_to_the_star(settings):
    case = matrix.Case("sql_transformation", "duckdb", "pandas", "airflow")
    settings.venv_airflow = settings.venv_local
    assert matrix.select([case], {}) == [case]
    paths = matrix.write_pipelines(case, settings)
    pipelines = [yaml.safe_load(path.read_text()) for path in paths]
    generation, ingestion, star, monthly = pipelines
    assert ingestion["source"]["name"] == "retail_airflow"
    assert star["sources"]["orders"]["table"] == "sqlite_retail_airflow_orders"
    assert star["prefix"] == "retail_airflow_"
    movements = {movement["name"]: movement for movement in monthly["movements"]}
    sales = movements["monthly_sales"]
    assert "query_file" not in sales
    assert ".retail_airflow_fact_sales" in sales["query"]
    assert sales["destination_table"] == (
        "${DEBUSSY__REFINED_DATASET}.retail_airflow_monthly_sales"
    )
    assert sales["destination_table"] in movements["best_segment"]["query"]
    ids = [pipeline["pipeline"]["id"] for pipeline in pipelines]
    runs = [step.command[-2:] for step in matrix.steps(case, settings)[1:]]
    assert runs == [
        [ids[0], "2026-01-02"],
        [ids[1], "2026-01-02"],
        [ids[0], "2026-01-03"],
        [ids[1], "2026-01-03"],
        [ids[2], "2026-01-03"],
        [ids[2], "2026-01-03"],
        [ids[3], "2026-01-03"],
    ]


def test_the_paths_of_the_raw_vault_are_the_ones_that_actian_reads(settings):
    case = matrix.Case("sql_transformation", "actian", "pandas", "local")
    text = matrix.chain_pipeline(case, matrix.RETAIL_INGESTION)
    assert matrix.PATH_SAFE_TIMESTAMP in text


def test_a_data_generation_runs_its_first_day_twice(settings):
    settings.venv_airflow = settings.venv_local
    local = matrix.Case("data_generation", "duckdb", "pandas", "local")
    steps = matrix.steps(local, settings)
    assert len(steps) == 2
    assert "2026-01-01" in steps[0].command
    assert "2026-01-02" in steps[0].command
    connection = json.loads(steps[0].variables[matrix.RETAIL_VARIABLE])
    assert connection["path"] == str(settings.retail(local))
    airflow = matrix.Case("data_generation", "duckdb", "pandas", "airflow")
    assert matrix.steps(airflow, settings)[1].command[-1] == "2026-01-02"
    assert settings.retail(airflow) != settings.retail(local)


def test_setup_airflow_prepares_the_dags_folder(settings, monkeypatch):
    settings.venv_airflow = settings.venv_local
    commands = []
    monkeypatch.setattr(
        matrix, "run_step", lambda step, log, dry_run: commands.append(step) or True
    )
    case = matrix.Case("ingestion", "duckdb", "pandas", "airflow")
    assert "no Airflow loader" in matrix.skip_reason(case, settings)
    for _ in range(2):  # a second setup keeps what is there
        matrix.setup_airflow(settings, io.StringIO(), dry_run=False)
    dags = settings.airflow_home / "dags"
    assert (dags / "tests").resolve() == settings.home / "pipelines" / "tests"
    assert (dags / ".airflowignore").read_text() == "tests/\n"
    assert "load_dags" in (dags / "debussy_tests.py").read_text()
    assert [step.command[1:] for step in commands] == [["db", "migrate"]] * 2
    assert matrix.skip_reason(case, settings) is None


def test_strict_fails_on_a_case_that_cannot_run(settings, tmp_path, monkeypatch):
    config = tmp_path / "e2e.toml"
    monkeypatch.setattr(matrix, "prepare", lambda *args: None)
    only = "flow=ingestion,source=sqlite,orchestrator=airflow,engine=pandas"
    # No venv_airflow: the case is skipped, which --strict turns into a failure.
    assert matrix.main(["--config", str(config), "--only", only, "--dry-run"]) == 0
    assert (
        matrix.main(["--config", str(config), "--only", only, "--dry-run", "--strict"])
        == 1
    )
    # A warehouse left out of the settings file is skipped without failing.
    only = "source=sqlite,warehouse=bigquery,orchestrator=local"
    assert (
        matrix.main(["--config", str(config), "--only", only, "--dry-run", "--strict"])
        == 0
    )


def test_cases_not_configured_are_counted_not_printed(
    settings, tmp_path, monkeypatch, capsys
):
    monkeypatch.setattr(matrix, "prepare", lambda *args: None)
    only = "flow=ingestion,orchestrator=local,engine=pandas,source=sqlite"
    assert (
        matrix.main(
            ["--config", str(tmp_path / "e2e.toml"), "--only", only, "--dry-run"]
        )
        == 0
    )
    output = capsys.readouterr().out
    assert "e2e_local_pandas_ingestion_sqlite_duckdb" in output
    assert "bigquery" not in output.splitlines()[0]
    assert "2 cases not configured (actian, bigquery): --list shows them" in output


def test_every_case_runs_its_example(settings):
    """Each case takes its example, renamed: an example of its own per
    source or warehouse and engine, with nothing but the names changed."""
    import yaml

    for case in matrix.all_cases():
        assert matrix.example_file(case).exists(), case.id
    case = matrix.Case("reverse_etl", "actian", "spark", "airflow")
    pipeline = yaml.safe_load(matrix.write_pipelines(case, settings)[0].read_text())
    example = yaml.safe_load(matrix.example_file(case).read_text())
    assert pipeline["name"] == pipeline["pipeline"]["id"] == case.id
    assert pipeline["engine"] == example["engine"]
    (movement,) = pipeline["movements"]
    assert "sqlite_sakila_e2e_spark_airflow " in movement["reverse_etl_query"]
    assert f"{case.id}_films_per_actor" in movement["extraction_query_from_temp"]
    assert (
        movement["destination_uri"]
        == "reverse_etl.films_per_actor_spark_airflow_actian"
    )
    ingestion = matrix.Case("ingestion", "duckdb", "pandas", "local", "ingres")
    pipeline = yaml.safe_load(
        matrix.write_pipelines(ingestion, settings)[0].read_text()
    )
    assert pipeline["source"]["connection"] == "env:E2E_TEST_INGRES"
    assert pipeline["movements"][0]["name"] == "e2e_pandas_local"
    assert (
        "${E2E_LOCAL_PANDAS_INGESTION_INGRES_DUCKDB_WINDOW_START}"
        in (pipeline["movements"][0]["extraction_query"])
    )


def test_a_changed_example_fails_its_cases(settings, tmp_path, monkeypatch):
    example = tmp_path / "composition.yaml"
    original = matrix.example_file(
        matrix.Case("reverse_etl", "duckdb", "pandas", "local")
    )
    example.write_text(
        original.read_text().replace("sqlite_sakila_film_actor", "other")
    )
    monkeypatch.setattr(matrix, "REPO", tmp_path)
    monkeypatch.setattr(matrix, "example_file", lambda case: example)
    case = matrix.Case("reverse_etl", "duckdb", "pandas", "local")
    with pytest.raises(matrix.ExampleChanged, match="reverse_etl_query"):
        matrix.write_pipelines(case, settings)


@pytest.mark.parametrize("source", matrix.SOURCES)
@pytest.mark.parametrize("engine", matrix.ENGINES)
def test_an_actian_ingestion_writes_folders_actian_can_read(source, engine, settings):
    """Actian reads the raw vault through Hadoop, which takes no ``:`` or space
    in a path: its cases write the timestamps as docs/local.md tells to."""
    import yaml

    case = matrix.Case("ingestion", "actian", engine, "local", source)
    pipeline = yaml.safe_load(matrix.write_pipelines(case, settings)[0].read_text())
    (movement,) = pipeline["movements"]
    folders = movement["data_partitioning"]["storage_partition_schema"]
    assert "WINDOW_START" not in folders
    assert matrix.DEFAULT_TIMESTAMP not in folders
    assert "data_interval_start.strftime('%Y-%m-%dT%H-%M-%S')" in folders
    assert "run_start.strftime('%Y-%m-%dT%H-%M-%S%z')" in folders
    # The extraction query still compares the source's timestamps.
    assert "_WINDOW_START}" in movement["extraction_query"]


def test_spark_cases_need_a_spark_engine_in_the_environment(tmp_path, monkeypatch):
    """A Spark case on an environment without engines.spark is skipped with
    the reason, instead of failing when the orchestrator builds it."""
    env = tmp_path / "env.yaml"
    env.write_text("warehouse: {type: actian, connection_id: x, catalog: db}\n")
    config = tmp_path / "e2e.toml"
    config.write_text(
        f"home = '{tmp_path}/home'\nvenv_local = '{tmp_path}/venv'\n"
        f"[warehouses.actian]\nenv = '{env}'\n"
    )
    settings = matrix.Settings.load(config)
    monkeypatch.setattr(matrix.shutil, "which", lambda name: "/usr/bin/java")
    spark = matrix.Case("reverse_etl", "actian", "spark", "local")
    pandas = matrix.Case("reverse_etl", "actian", "pandas", "local")
    assert "has no engines.spark" in matrix.skip_reason(spark, settings)
    assert matrix.skip_reason(pandas, settings) is None
    env.write_text(
        env.read_text() + "engines: {spark: {runner: local, staging_bucket: b}}\n"
    )
    assert matrix.skip_reason(spark, settings) is None
