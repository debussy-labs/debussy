"""``debussy migrate`` on the 1.x examples of tag v1.2.0 (project and bucket
names replaced), compared with the committed result, plus each rewrite."""

import io
import os
import shutil
import warnings
from pathlib import Path

import pytest
import yaml

from debussy.application.migrate.pipelines import (
    KEY,
    Migrated,
    _parts,
    migrate_pipeline,
)
from debussy.application.migrate.table_types import (
    is_table_definition,
    migrate_table_types,
    python_definitions,
)
from debussy.application.migrate.templates import rewrite_jinja
from debussy.core.config.loading import composition_type_of, load_yaml_pipeline
from debussy.core.config.pipeline import ConfigPipeline, pipeline_from_config
from debussy.core.deprecation import DebussyDeprecationWarning
from debussy.interface.cli import main

FIXTURES = Path(__file__).parent / "fixtures"
V1 = FIXTURES / "v1"
MIGRATED = FIXTURES / "v1_migrated"
UPDATE = os.environ.get("DEBUSSY_UPDATE_SNAPSHOTS") == "1"


def run(*args) -> tuple[int, str]:
    out = io.StringIO()
    code = main(["migrate", *map(str, args)], out=out)
    return code, out.getvalue()


@pytest.fixture
def project(tmp_path):
    root = tmp_path / "dags"
    shutil.copytree(V1, root)
    return root


def _tree(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): path.read_text()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def test_the_1x_examples_migrate_to_the_committed_result(project):
    code, output = run(project, "--write")
    assert code == 0, output
    if UPDATE:
        shutil.rmtree(MIGRATED, ignore_errors=True)
        shutil.copytree(project, MIGRATED)
    assert _tree(project) == _tree(MIGRATED)


def test_migrating_twice_changes_nothing(project):
    run(project, "--write")
    before = _tree(project)
    code, output = run(project, "--check")
    assert code == 0
    assert "Would change 0 file(s)" in output
    assert _tree(project) == before


def test_without_write_nothing_changes_and_check_fails(project):
    before = _tree(project)
    code, output = run(project, "--check", "--diff")
    assert code == 1
    assert "Run with --write to apply" in output
    assert "+pipeline:" in output
    assert _tree(project) == before
    code, _ = run(project)
    assert code == 0


def test_the_report_lists_what_is_left_by_hand(project):
    _, output = run(project)
    assert "mysql_sakila_ingestion_yamless.py" in output
    assert "import of debussy_concert.core.service.injection" in output
    assert "guessed from the keys: check it" in output
    assert "deleted: debussy_dags.py loads" in output


def test_easy_setup_files_go_and_custom_code_stays(project):
    run(project, "--write")
    ingestion = project / "examples/data_ingestion/mysql_sakila_ingestion"
    assert not (ingestion / "mysql_sakila_ingestion_daily.py").exists()
    assert (ingestion / "mysql_sakila_ingestion_yamless.py").exists()
    assert (ingestion / "mysql_sakila_ingestion_daily_old_setup.py").exists()
    loader = (project / "debussy_dags.py").read_text()
    assert "pipelines_dir='examples'" in loader
    assert "environment_file='examples/environment.yaml'" in loader


def _pipelines(root: Path) -> list[Path]:
    return sorted(
        path
        for path in root.rglob("*.yaml")
        if path.name.startswith("composition") and composition_type_of(path)
    )


def test_every_migrated_pipeline_loads_without_warnings(project, monkeypatch):
    run(project, "--write")
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(project))
    environment = project / "examples/environment.yaml"
    pipelines = _pipelines(project)
    assert len(pipelines) == 10
    for path in pipelines:
        with warnings.catch_warnings():
            warnings.simplefilter("error", DebussyDeprecationWarning)
            config, _ = load_yaml_pipeline(path, environment)
        assert config.pipeline.id


def test_the_dag_ids_do_not_change(project, monkeypatch):
    pytest.importorskip("airflow")
    import yaml

    from debussy.orchestrator.airflow.dag.loader import build_dag

    run(project, "--write")
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(project))
    environment = project / "examples/environment.yaml"
    for path in _pipelines(project):
        old = yaml.safe_load((V1 / path.relative_to(project)).read_text())
        config, composition_cls = load_yaml_pipeline(path, environment)
        dag = build_dag(config, composition_cls)
        assert dag.dag_id == old["dag_parameters"]["dag_id"]
        assert dag.catchup == old["dag_parameters"].get("catchup", False)
        assert dag.max_active_runs == old["dag_parameters"].get("max_active_runs", 16)


# ---------------------------------------------------------------------------
# Rewrites
# ---------------------------------------------------------------------------
def migrate_text(text: str, setup=None) -> Migrated:
    return migrate_pipeline(Path("/p/pipe.yaml"), text, setup, Path("/p"))


def test_template_names_change_only_inside_jinja():
    text = (
        "query: SELECT execution_date, '{{ execution_date }}' AS d\n"
        "end: '{{ next_execution_date }}'\n"
        "doubled: x = '{{{{ execution_date }}}}'\n"
        "ts: '{{ dag_run.start_date.strftime(\"%Y\") }}'\n"
        "p: \"{{ macros.ds_format(execution_date, '%Y-%m-%dT%H:%M:%S+00:00', '%Y%m%d%H') }}\"\n"
    )
    new, changes = rewrite_jinja(text)
    assert new == (
        "query: SELECT execution_date, '{{ logical_date }}' AS d\n"
        "end: '{{ data_interval_end }}'\n"
        "doubled: x = '{{{{ logical_date }}}}'\n"
        "ts: '{{ run_start.strftime(\"%Y\") }}'\n"
        "p: \"{{ logical_date.strftime('%Y%m%d%H') }}\"\n"
    )
    assert len(changes) == 4


def test_the_pipeline_section_keeps_comments_and_moves_airflow_keys():
    text = (
        "composition_type: rdbms_ingestion\n"
        "name: n\n"
        "dag_parameters:  # the DAG\n"
        "  dag_id: n\n"
        "  catchup: false  # no backfill\n"
        "  schedule_interval: '@daily'\n"
        "  start_date: {year: 2022, month: 1, day: 1}\n"
        "  dagrun_timeout: 60\n"
        "  default_args:\n"
        "    owner: me\n"
        "    retries: 2\n"
        "ingestion_parameters: []\n"
    )
    migrated = migrate_text(text)
    assert migrated.new == (
        "composition_type: rdbms_ingestion\n"
        "name: n\n"
        "pipeline:  # the DAG\n"
        "  id: n\n"
        "  schedule: '@daily'\n"
        "  start_date: {year: 2022, month: 1, day: 1}\n"
        "  retries: 2\n"
        "  airflow:\n"
        "    catchup: false  # no backfill\n"
        "    dagrun_timeout: 60\n"
        "    default_args:\n"
        "      owner: me\n"
        "movements: []\n"
    )


def test_default_args_with_only_retries_disappears():
    text = "name: n\ndag_parameters:\n  dag_id: n\n  default_args:\n    retries: 1\n"
    migrated = migrate_text(
        text, {"composition_type": "rdbms_ingestion", "source": "x"}
    )
    assert "default_args" not in migrated.new
    assert "  retries: 1\n" in migrated.new
    assert "airflow" not in migrated.new


def test_dataproc_settings_become_the_spark_engine():
    text = (
        "composition_type: rdbms_ingestion\n"
        "secret_manager_uri: projects/p/secrets/s\n"
        "dataproc_serverless_config:\n"
        "  subnet: s\n"
        "  pip_packages: [google-cloud-secret-manager]\n"
        "  spark_jars_packages:\n"
        "    - gs://b/mysql.jar\n"
        "    - org.postgresql:postgresql:42.4.0\n"
        "  pyspark_script: gs://b/jdbc_to_gcs_hash_key_serverless.py\n"
        "pipeline:\n"
        "  id: n\n"
    )
    migrated = migrate_text(text)
    assert migrated.new == (
        "composition_type: rdbms_ingestion\n"
        "source:\n"
        "  connection: projects/p/secrets/s\n"
        "engine:\n"
        "  type: spark\n"
        "  runner: dataproc_serverless\n"
        "  options:\n"
        "    subnet: s\n"
        "  packages:\n"
        "  - org.postgresql:postgresql:42.4.0\n"
        "  jar_file_uris:\n"
        "  - gs://b/mysql.jar\n"
        "pipeline:\n"
        "  id: n\n"
    )


def test_old_reverse_etl_types_and_destinations():
    text = (
        "composition_type: reverse_etl_bigquery_to_mysql\n"
        "pipeline:\n  id: n\n"
        "extraction_movements:\n"
        "  - name: m\n"
        "    destination_type: rdbms\n"
    )
    migrated = migrate_text(text)
    assert "composition_type: reverse_etl_warehouse_to_rdbms\n" in migrated.new
    assert "    destination_type: mysql\n" in migrated.new


def test_variables_of_1x():
    text = (
        "composition_type: rdbms_ingestion\n"
        "pipeline:\n  id: n\n"
        "a: ${DEBUSSY_CONCERT__DAGS_FOLDER}/schemas/t.yaml\n"
        "b: ${DEBUSSY_CONCERT__DAGS_FOLDER}/../other/t.yaml\n"
        "c: ${DEBUSSY_CONCERT__PROJECT}\n"
        "d: gs://${DEBUSSY__ARTIFACT_BUCKET}/x\n"
    )
    migrated = migrate_text(text)
    assert "a: ${DEBUSSY__PIPELINE_FOLDER}/schemas/t.yaml\n" in migrated.new
    assert "b: ${DEBUSSY__DAGS_FOLDER}/../other/t.yaml\n" in migrated.new
    assert "c: ${DEBUSSY__PROJECT}\n" in migrated.new
    assert "d: ${DEBUSSY__ARTIFACT_BUCKET}/x\n" in migrated.new


def test_os_env_prefix_from_the_window_variables():
    text = (
        "name: n\nsource_type: mysql\n"
        "dag_parameters:\n  dag_id: n\n"
        "ingestion_parameters:\n"
        "  - name: t\n"
        "    q: \"'{{ ${SALES_WINDOW_START} }}' and '{{ ${SALES_WINDOW_END} }}'\"\n"
    )
    migrated = migrate_text(text)
    assert migrated.new.startswith(
        "composition_type: rdbms_ingestion\nos_env_prefix: SALES\n"
    )


def test_inline_dag_parameters_is_left_by_hand():
    migrated = migrate_text("composition_type: x\ndag_parameters: {dag_id: n}\n")
    assert "dag_parameters: {dag_id: n}" in migrated.new
    assert any("inline" in step for step in migrated.manual)


# ---------------------------------------------------------------------------
# The pipeline section
# ---------------------------------------------------------------------------
def test_dag_parameters_warns_and_keeps_the_dag_arguments():
    config = {"dag_parameters": {"dag_id": "n", "catchup": True, "schedule": None}}
    with pytest.warns(DebussyDeprecationWarning, match="debussy migrate"):
        pipeline = pipeline_from_config(config, "p.yaml")
    assert pipeline.id == "n"
    assert pipeline.options("airflow") == {"catchup": True}


def test_both_sections_fail():
    with pytest.raises(ValueError, match="Set pipeline only"):
        pipeline_from_config({"pipeline": {"id": "n"}, "dag_parameters": {}}, "p")


def test_an_unknown_pipeline_key_names_the_neutral_keys():
    with pytest.raises(ValueError, match="pipeline.airflow.catchup"):
        ConfigPipeline.from_dict({"id": "n", "catchup": True})


def test_dag_arguments_of_the_neutral_keys():
    pytest.importorskip("airflow")
    import datetime as dt

    from debussy.orchestrator.airflow.dag.arguments import dag_arguments

    pipeline = ConfigPipeline.from_dict(
        {
            "id": "n",
            "tags": ["a:b"],
            "timezone": "America/Sao_Paulo",
            "start_date": {"year": 2022, "month": 1, "day": 1},
            "retries": 2,
            "retry_delay": 30,
            "airflow": {"catchup": False, "default_args": {"owner": "me"}},
        }
    )
    arguments = dag_arguments(pipeline)
    assert arguments["tags"] == ["a:b"]
    assert arguments["start_date"].utcoffset() == dt.timedelta(hours=-3)
    assert arguments["catchup"] is False
    assert arguments["default_args"] == {
        "owner": "me",
        "retries": 2,
        "retry_delay": dt.timedelta(seconds=30),
    }
    clash = ConfigPipeline.from_dict(
        {"id": "n", "schedule": "@daily", "airflow": {"schedule": "@hourly"}}
    )
    with pytest.raises(ValueError, match="not both"):
        dag_arguments(clash)


def test_python_configs_take_the_old_dag_parameters():
    from debussy.core.config.dag_parameters import ConfigDagParameters
    from debussy.pipeline.reverse_etl.config import ConfigReverseEtl

    old = ConfigDagParameters(dag_id="n", catchup=True, schedule="@daily")
    with pytest.warns(DebussyDeprecationWarning, match="pass pipeline="):
        config = ConfigReverseEtl(
            name="n",
            description="d",
            dag_parameters=old,
            extraction_movements=[],
            environment=None,
        )
    assert config.pipeline.id == "n"
    assert config.pipeline.schedule == "@daily"
    assert config.pipeline.options("airflow") == {"catchup": True}
    with pytest.warns(DebussyDeprecationWarning, match="read config.pipeline"):
        assert config.dag_parameters.dag_id == "n"


def table_types(text: str) -> Migrated:
    return migrate_table_types(Migrated(Path("t.yaml"), text, text))


def test_a_table_definition_moves_to_iso_types():
    migrated = table_types(
        "# The actors\n"
        "fields:\n"
        "  - name: at  # when\n"
        "    data_type: TIMESTAMP  # UTC\n"
        "  - {name: price, data_type: NUMERIC, constraint: null}\n"
        "  - name: item\n"
        "    data_type: 'record'\n"
        "    fields:\n"
        "      - {data_type: DATETIME, name: x}\n"
    )
    assert migrated.new == (
        "# The actors\n"
        "type_system: iso\n"
        "fields:\n"
        "  - name: at  # when\n"
        "    data_type: TIMESTAMP WITH TIME ZONE  # UTC\n"
        '  - {name: price, data_type: "NUMERIC(38, 9)", constraint: null}\n'
        "  - name: item\n"
        "    data_type: 'ROW'\n"
        "    fields:\n"
        "      - {data_type: TIMESTAMP, name: x}\n"
    )
    assert migrated.changes
    assert not migrated.manual
    again = table_types(migrated.new)
    assert again.new == migrated.new
    assert not again.changes


def test_a_definition_inside_a_pipeline_moves_to_iso_types():
    migrated = table_types(
        "ingestion_parameters:\n"
        "  movements:\n"
        "    - name: actor\n"
        "      raw_table_definition:\n"
        "        fields:\n"
        "          - {name: id, data_type: INT64}\n"
        "      other: 1\n"
        "    - name: film\n"
        "      raw_table_definition: tables/film.yaml\n"
    )
    assert (
        "      raw_table_definition:\n"
        "        type_system: iso\n"
        "        fields:\n"
        "          - {name: id, data_type: BIGINT}\n"
        "      other: 1\n"
    ) in migrated.new
    assert not migrated.manual


@pytest.mark.parametrize(
    "text",
    [
        "fields:\n  - {name: a, data_type: STRNG}\n",
        "fields:\n  - name: a\n    data_type:\n      INT64\n",
    ],
)
def test_a_definition_it_cannot_rewrite_stays_and_is_reported(text):
    migrated = table_types(text)
    assert migrated.new == text
    assert "not converted to ISO SQL" in migrated.manual[0]


def test_definitions_in_python_are_left_by_hand():
    text = 'm = {"raw_table_definition": {"fields": [\n{"data_type": "INT64"}]}}\n'
    assert python_definitions(Path("p.py"), text)[0].startswith("line 2: column types")
    assert python_definitions(Path("p.py"), text + '"type_system"') == []
    assert python_definitions(Path("p.py"), "raw_table_definition = 'a.yaml'") == []


def test_a_document_marker_and_a_commented_type_stay():
    migrated = table_types(
        "---\nfields:\n  # data_type: whatever\n  - {name: a, data_type: INT64}\n"
    )
    assert migrated.new == (
        "---\ntype_system: iso\nfields:\n  # data_type: whatever\n"
        "  - {name: a, data_type: BIGINT}\n"
    )


def test_a_file_that_is_not_yaml_is_no_table_definition():
    assert not is_table_definition("data_type: [\n")


def test_the_parts_of_a_key_need_the_line_of_a_key():
    assert _parts(KEY, "  retries: 2") == ("  ", "retries", " 2")
    with pytest.raises(ValueError, match="Not the line of a YAML key: '- item'"):
        _parts(KEY, "- item")


def test_a_dataproc_config_with_a_script_and_jars_of_its_own():
    migrated = migrate_pipeline(
        Path("/p/pipe.yaml"),
        "name: sales\n"
        "extraction_engine: spark\n"
        "dataproc_config:  # the cluster\n"
        "  num_workers: 2\n"
        "  pyspark_script: gs://code/my_job.py\n"
        "  spark_jars_packages: 'org.acme:driver:1.0, gs://jars/other.jar'\n",
        None,
        Path("/p"),
    )
    assert yaml.safe_load(migrated.new)["engine"] == {
        "type": "spark",
        "options": {"num_workers": 2},
        "packages": ["org.acme:driver:1.0"],
        "jar_file_uris": ["gs://jars/other.jar"],
        "main_file_uri": "gs://code/my_job.py",
    }
    assert "extraction_engine" not in migrated.new
    assert any("my_job.py became engine.main_file_uri" in s for s in migrated.manual)
    assert "the comments inside dataproc_config were not kept" in migrated.manual


def test_two_dataproc_configs_are_left_to_the_user():
    text = (
        "name: sales\ndataproc_config:\n  num_workers: 2\n"
        "dataproc_serverless_config:\n  ttl: 1\n"
    )
    migrated = migrate_pipeline(Path("/p/pipe.yaml"), text, None, Path("/p"))
    assert "num_workers: 2" in migrated.new
    assert "both dataproc_config and dataproc_serverless_config: keep one" in (
        migrated.manual
    )


_EASY_SETUP = """\
from debussy_concert.utils.composition import airflow_easy_setup

debussy_composition = airflow_easy_setup(
    rel_path_env_file="environment.yaml",
    rel_path_composition_file="{composition}",
    composition_type="rdbms_ingestion",
)
dag = debussy_composition.auto_play()
"""


def test_what_applies_to_the_whole_project(tmp_path):
    (tmp_path / "old.py").write_text(_EASY_SETUP.format(composition="gone.yaml"))
    (tmp_path / "loader.py").write_text(
        "from debussy.orchestrator.airflow import load_dags\nload_dags(globals())\n"
    )
    code, out = run(tmp_path)
    assert code == 0
    assert "! a load_dags file exists already" in out
    assert "! gone.yaml (named by an airflow_easy_setup call) is not under" in out
    assert "pass --dags-folder" in out
    assert "2 step(s) left to do by hand" in out


def test_one_file_and_files_that_cannot_be_read(tmp_path, capsys):
    query = tmp_path / "query.sql"
    query.write_text("SELECT '${DEBUSSY_CONCERT__X}'")
    (tmp_path / "latin.sql").write_bytes(b"SELECT '\xe9'")
    (tmp_path / "broken.yaml").write_text("a: [")
    assert "Would change 1 file(s)" in run(query)[1]
    assert "Would change 1 file(s)" in run(tmp_path)[1]
    assert run(tmp_path / "missing")[0] == 2
    assert "does not exist" in capsys.readouterr().err
