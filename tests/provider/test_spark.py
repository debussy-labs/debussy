"""The Spark runners (debussy.routing.spark) and the Spark motif."""

import hashlib
import json
import os
import shlex
import shutil
import sqlite3
import sys
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import inject
import pytest

from debussy.core import local
from debussy.core.config.loading import load_yaml_pipeline
from debussy.core.contracts.actions import spark as spark_contract
from debussy.core.contracts.tasks import RunContext
from debussy.core.contracts.workflow import build_workflow
from debussy.core.local import system_path
from debussy.orchestrator.local import LocalWorkflowService, run_plan, validate_plan
from debussy.orchestrator.local.actions import actions as local_actions
from debussy.provider.cloud import nocloud
from debussy.provider.cloud.nocloud import spark as local_runner
from debussy.routing import spark

REPO_ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = REPO_ROOT / "examples/data_ingestion/sqlite_sakila_ingestion"
ENVIRONMENT = REPO_ROOT / "examples/environment.yaml"

PARAMS = {
    "name": "dbyab12cd34-sakila-actor",
    "project": "p",
    "region": "us-central1",
    "zone": "us-central1-a",
    "connection_id": "c",
    "staging_bucket": "gs://staging/prefix",
    "options": {
        "subnet": "s",
        "machine_type": "n1-standard-2",
        "num_workers": 0,
        "parallelism": 4,
    },
}


def test_the_providers_declare_the_runners():
    assert {"dataproc", "dataproc_serverless", "local"} <= set(spark.registered())
    assert spark.has_runtime("dataproc")
    assert not spark.has_runtime("dataproc_serverless")
    assert not spark.has_runtime("local")
    assert spark.uses_packaged_files("local")
    assert not spark.uses_packaged_files("dataproc")
    with pytest.raises(ValueError, match="Unknown Spark runner 'emr'"):
        spark.declaration("emr")


def test_every_spark_action_runs_locally():
    assert spark_contract.ACTIONS == ("spark.start", "spark.submit", "spark.stop")
    for name in spark_contract.ACTIONS:
        assert name in local_actions


def test_run_calls_the_runner_function(monkeypatch):
    calls = []
    monkeypatch.setattr(local_runner, "submit", lambda **params: calls.append(params))
    spark.run("spark.submit", "local", name="job", main_file_uri="/job.py")
    assert calls == [{"name": "job", "main_file_uri": "/job.py"}]


# ---------------------------------------------------------------------------
# dataproc
# ---------------------------------------------------------------------------
def test_dataproc_start_creates_a_cluster_with_the_staging_bucket_name():
    pytest.importorskip("google.protobuf")
    from debussy.provider.cloud.gcp.dataproc import cluster_runner as dataproc_runner

    action, params, templated = dataproc_runner.request(
        "spark.start",
        {**PARAMS, "packages": ["org.postgresql:postgresql:42.4.0"]},
    )
    assert action == "dataproc.create_cluster"
    assert templated == {"cluster_name"}
    config = params["cluster_config"]
    # Dataproc takes the bucket's name, not a gs:// URI with a prefix.
    assert config["temp_bucket"] == "staging"
    properties = config["software_config"]["properties"]
    assert properties["spark:spark.jars.packages"] == "org.postgresql:postgresql:42.4.0"
    assert properties["spark:spark.default.parallelism"] == "4"
    assert config["secondary_worker_config"]["num_instances"] == 0
    assert config["gce_cluster_config"]["zone_uri"] == "us-central1-a"


def test_dataproc_takes_a_whole_cluster_config_as_it_is():
    from debussy.provider.cloud.gcp.dataproc import cluster_runner as dataproc_runner

    whole = {"master_config": {"machine_type_uri": "e2-standard-4"}}
    _, params, _ = dataproc_runner.request(
        "spark.start", {**PARAMS, "options": {"cluster_config": whole}}
    )
    assert params["cluster_config"] == whole


def test_dataproc_submit_and_stop_name_the_cluster():
    from debussy.provider.cloud.gcp.dataproc import cluster_runner as dataproc_runner

    action, params, templated = dataproc_runner.request(
        "spark.submit",
        {**PARAMS, "main_file_uri": "gs://a/job.py", "args": ["x", 1]},
    )
    assert (action, templated) == ("dataproc.submit_job", {"job"})
    assert params["job"]["placement"]["cluster_name"] == PARAMS["name"]
    assert params["job"]["pyspark_job"] == {
        "main_python_file_uri": "gs://a/job.py",
        "args": ["x", 1],
    }
    action, params, _ = dataproc_runner.request("spark.stop", PARAMS)
    assert action == "dataproc.delete_cluster"
    assert params["cluster_name"] == PARAMS["name"]
    assert params["gcp_conn_id"] == "c"


def test_dataproc_cuts_a_plain_name_but_not_a_template():
    from debussy.provider.cloud.gcp.dataproc import cluster_runner as dataproc_runner

    long_name = "x" * 50
    assert dataproc_runner.cluster_name(long_name) == "x" * 34
    template = "dby{{ ti.xcom_pull(task_ids='spark_id') }}-sakila-actor"
    assert dataproc_runner.cluster_name(template) == template


# ---------------------------------------------------------------------------
# dataproc_serverless
# ---------------------------------------------------------------------------
def test_serverless_submit_creates_a_batch():
    from debussy.provider.cloud.gcp.dataproc import serverless_runner

    action, params, templated = serverless_runner.request(
        "spark.submit",
        {
            **PARAMS,
            "options": {
                "subnet": "s",
                "service_account": "sa@p.iam",
                "runtime_version": "2.2",
                "spark_jars_packages": ["gs://lib/driver.jar"],
            },
            "main_file_uri": "gs://a/job.py",
            "packages": ["org.postgresql:postgresql:42.4.0"],
        },
    )
    assert (action, templated) == ("dataproc.create_batch", {"batch", "batch_id"})
    assert params["batch_id"] == PARAMS["name"]
    batch = params["batch"]
    assert batch["pyspark_batch"]["jar_file_uris"] == ["gs://lib/driver.jar"]
    assert batch["environment_config"]["execution_config"] == {
        "subnetwork_uri": "s",
        "service_account": "sa@p.iam",
    }
    assert batch["runtime_config"] == {
        "properties": {"spark.jars.packages": "org.postgresql:postgresql:42.4.0"},
        "version": "2.2",
    }
    with pytest.raises(ValueError, match="no action 'spark.start'"):
        serverless_runner.request("spark.start", PARAMS)


# ---------------------------------------------------------------------------
# local
# ---------------------------------------------------------------------------
def test_local_command_maps_storage_uris_under_the_storage_root(tmp_path, monkeypatch):
    monkeypatch.setenv(nocloud.STORAGE_ROOT_VARIABLE, str(tmp_path))
    line = local_runner.command(
        {
            "name": "job",
            "options": {"spark_submit": "spark-submit", "master": "local[2]"},
            "main_file_uri": "/pkg/rdbms_to_storage.py",
            "packages": ["org.xerial:sqlite-jdbc:3.47.1.0"],
            "properties": {"spark.ui.enabled": "false"},
            "args": [
                "jdbc:mysql://{host}:{jdbc_port|port}/sakila{jdbc_options|}",
                "gs://staging/debussy/credentials/x.json",
                "gs://raw/t/_ts_window_start=2006-02-15 00:00:00",
            ],
        }
    )
    assert line == [
        "spark-submit",
        "--master",
        "local[2]",
        "--name",
        "job",
        "--packages",
        "org.xerial:sqlite-jdbc:3.47.1.0",
        "--conf",
        "spark.ui.enabled=false",
        "/pkg/rdbms_to_storage.py",
        "jdbc:mysql://{host}:{jdbc_port|port}/sakila{jdbc_options|}",
        _job_path(tmp_path / "staging/debussy/credentials/x.json"),
        _job_path(tmp_path / "raw/t/_ts_window_start=2006-02-15 00:00:00"),
    ]


def _job_path(path):
    """``path`` as a job gets it."""
    return Path(system_path(str(path))).as_posix()


def _submitted(monkeypatch, **params):
    """The command line and the environment of a job on Windows."""
    seen = {}

    def run(line, env, **options):
        seen.update(line=line, env=env)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(local, "WINDOWS", True)
    monkeypatch.setattr(local_runner, "WINDOWS", True)
    monkeypatch.setattr(local_runner, "spark_submit", lambda: ["spark-submit"])
    monkeypatch.setattr(local_runner.subprocess, "run", run)
    monkeypatch.delenv(nocloud.STORAGE_ROOT_VARIABLE, raising=False)
    monkeypatch.setenv("JAVA_TOOL_OPTIONS", "-Xmx1g")
    local_runner.submit(name="job", main_file_uri="C:/pkg/job.py", **params)
    return seen["line"], seen["env"]


def test_on_windows_python_runs_the_job_and_starts_spark_submit(monkeypatch, tmp_path):
    """``spark-submit.cmd`` cuts an argument with several lines."""
    monkeypatch.delenv("HADOOP_HOME", raising=False)
    monkeypatch.setenv(local.LOCAL_HOME_VARIABLE, str(tmp_path))
    monkeypatch.setattr(local_runner, "cached_jar", lambda *known: "/jars/files.jar")
    query = "/* at 10:30 */ SELECT *\nFROM t"
    line, env = _submitted(
        monkeypatch,
        packages=["org.xerial:sqlite-jdbc:3.47.1.0"],
        properties={"spark.driver.extraClassPath": "/own.jar"},
        args=[query, "C:\\lake\\ts=10:30\\*.parquet", "jdbc:sqlite:{path}"],
    )
    assert line == [
        *(sys.executable, "C:/pkg/job.py", query),
        *("C:/lake/ts=10%3A30/*.parquet", "jdbc:sqlite:{path}"),
    ]
    files = str(Path("/jars/files.jar").resolve())
    assert shlex.split(env["PYSPARK_SUBMIT_ARGS"]) == [
        *("--master", "local[*]", "--name", "job"),
        *("--packages", "org.xerial:sqlite-jdbc:3.47.1.0", "--conf"),
        f"spark.hadoop.fs.file.impl={local_runner.WINDOWS_FILES_CLASS}",
        *("--conf", f"spark.driver.extraClassPath={files}{os.pathsep}/own.jar"),
        "pyspark-shell",
    ]
    assert (Path(env["HADOOP_HOME"]) / "bin/winutils.exe").read_bytes() == b""
    assert env["JAVA_TOOL_OPTIONS"] == "-Xmx1g -Duser.timezone=UTC"


def test_on_windows_a_hadoop_home_keeps_hadoops_own_files(monkeypatch):
    monkeypatch.setenv("HADOOP_HOME", "C:/hadoop")
    _, env = _submitted(monkeypatch)
    assert env["HADOOP_HOME"] == "C:/hadoop"
    assert "--conf" not in env["PYSPARK_SUBMIT_ARGS"]


def test_on_windows_another_spark_submit_runs_the_job_itself(monkeypatch):
    line, env = _submitted(monkeypatch, options={"spark_submit": "my-submit"})
    assert line[0] == "my-submit"
    assert "PYSPARK_SUBMIT_ARGS" not in env
    assert env["JAVA_TOOL_OPTIONS"].endswith("-Duser.timezone=UTC")


def test_local_errors_show_the_traceback_not_the_info_logs():
    stderr = (
        "26/12/08 INFO SparkContext: Running Spark\n"
        "Traceback (most recent call last):\n"
        '  File "job.py", line 1\n'
        "ValueError: boom\n"
        "26/12/08 INFO ShutdownHookManager: Deleting directory\n"
    )
    assert local_runner.error_text(stderr).startswith("Traceback")
    assert "ValueError: boom" in local_runner.error_text(stderr)
    assert local_runner.error_text("a INFO b\nreal error") == "real error"
    no_java = (
        "JAVA_HOME is not set\nTraceback (most recent call last):\n"
        "PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited"
    )
    assert local_runner.error_text(no_java) == "JAVA_HOME is not set"


# ---------------------------------------------------------------------------
# The motif
# ---------------------------------------------------------------------------
def _plan(monkeypatch, pipeline, **spark_config):
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(REPO_ROOT))
    config, composition_cls = load_yaml_pipeline(pipeline, ENVIRONMENT)
    if spark_config:
        from debussy.pipeline.data_ingestion.config.rdbms import (
            ConfigRdbmsDataIngestion,
        )

        config = ConfigRdbmsDataIngestion(
            **{**config.__dict__, "spark_config": spark_config}
        )
    try:
        return build_workflow(config, composition_cls, LocalWorkflowService())
    finally:
        inject.clear()


def _motif_tasks(plan):
    return {
        task.id.rpartition(".")[2]: task.spec
        for task in plan.tasks.values()
        if "SparkExportRdbmsTableToStorageMotif" in task.id
    }


def test_a_runner_without_a_runtime_only_submits(monkeypatch):
    plan = _plan(monkeypatch, EXAMPLE / "composition_spark.yaml")
    assert validate_plan(plan) == []
    tasks = _motif_tasks(plan)
    assert list(tasks) == [
        "begin_film_actor",
        "spark_id",
        "stage_credentials",
        "jdbc_to_raw_vault",
        "delete_credentials",
    ]
    submit = tasks["jdbc_to_raw_vault"]
    assert submit.action == "spark.submit"
    assert submit.params["runner"] == "local"
    # The local runner reads the job file of the installed package.
    job = Path(submit.params["main_file_uri"]).as_posix()
    assert job.endswith("debussy/engine/spark/rdbms_to_storage.py")
    assert Path(submit.params["main_file_uri"]).is_file()
    assert submit.params["packages"] == ["org.xerial:sqlite-jdbc:3.47.1.0"]
    assert submit.params["args"][:2] == ["org.sqlite.JDBC", "jdbc:sqlite:{path}"]
    assert tasks["delete_credentials"].always_run


def test_a_runner_with_a_runtime_starts_and_stops_it(monkeypatch):
    plan = _plan(
        monkeypatch,
        EXAMPLE / "composition_spark.yaml",
        runner="dataproc",
        options=PARAMS["options"],
        packages=["org.xerial:sqlite-jdbc:3.47.1.0"],
    )
    tasks = _motif_tasks(plan)
    assert list(tasks) == [
        "begin_film_actor",
        "spark_id",
        "stage_credentials",
        "start_spark",
        "jdbc_to_raw_vault",
        "stop_spark",
        "delete_credentials",
    ]
    assert tasks["start_spark"].action == "spark.start"
    assert tasks["start_spark"].params["packages"] == [
        "org.xerial:sqlite-jdbc:3.47.1.0"
    ]
    assert tasks["stop_spark"].action == "spark.stop"
    assert tasks["stop_spark"].always_run
    # The job file is the copy env create uploads to the artifact bucket.
    assert (
        tasks["jdbc_to_raw_vault"]
        .params["main_file_uri"]
        .startswith("gs://my-artifacts-bucket/debussy/")
    )


def _spark_ready() -> bool:
    try:
        import pyspark  # noqa: F401
    except ModuleNotFoundError:
        return False
    return bool(shutil.which("java") or os.environ.get("JAVA_HOME"))


@pytest.mark.skipif(not _spark_ready(), reason="needs the spark extra and Java")
def test_the_local_runner_reads_times_in_utc(tmp_path, monkeypatch):
    """JDBC reads a time without a zone in the zone of the JVM."""
    job, zone = tmp_path / "job.py", tmp_path / "zone.txt"
    job.write_text(
        "import sys\n"
        "from pyspark.sql import SparkSession\n"
        "spark = SparkSession.builder.getOrCreate()\n"
        "zone = spark._jvm.java.util.TimeZone.getDefault().getID()\n"
        "open(sys.argv[1], 'w').write(zone)\n"
    )
    monkeypatch.setenv("TZ", "America/Sao_Paulo")
    local_runner.submit(name="zone", main_file_uri=str(job), args=[str(zone)])
    assert zone.read_text() == "UTC"


@pytest.mark.skipif(not _spark_ready(), reason="needs the spark extra and Java")
def test_run_the_spark_pipeline_locally(tmp_path, monkeypatch):
    """The example end to end: SQLite -> spark-submit -> storage -> DuckDB."""
    duckdb = pytest.importorskip("duckdb")
    source = tmp_path / "sakila.db"
    with sqlite3.connect(source) as connection:
        connection.executescript((EXAMPLE / "sakila.sql").read_text())
    monkeypatch.setenv("SQLITE_SAKILA_CONNECTION", json.dumps({"path": str(source)}))
    monkeypatch.setenv(nocloud.STORAGE_ROOT_VARIABLE, str(tmp_path / "storage"))
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, str(tmp_path / "warehouse.duckdb"))
    plan = _plan(monkeypatch, EXAMPLE / "composition_spark.yaml")

    run = run_plan(
        plan,
        RunContext(
            logical_date=datetime(2006, 2, 15),
            data_interval_end=datetime(2006, 2, 16),
            dag_id="sqlite_sakila_ingestion_spark",
            run_id="test",
        ),
    )

    assert run.succeeded, [task.error for task in run.tasks if task.error]
    rows = (
        duckdb.connect(str(tmp_path / "warehouse.duckdb"))
        .sql(
            "SELECT count(*), count(DISTINCT _hash_key) "
            "FROM debussy_raw.sqlite_sakila_film_actor"
        )
        .fetchall()
    )
    assert rows == [(5, 5)]
    # The staged credentials are gone.
    credentials = tmp_path / "storage/my-staging-bucket/debussy/credentials"
    assert not any(path.is_file() for path in credentials.rglob("*"))


# ---------------------------------------------------------------------------
# The local runner and cloud storage
# ---------------------------------------------------------------------------
def test_local_jobs_get_the_storage_connector_without_a_storage_root(monkeypatch):
    from debussy.provider.cloud.gcp.dataproc import connector as gcp_spark

    monkeypatch.delenv(nocloud.STORAGE_ROOT_VARIABLE, raising=False)
    monkeypatch.setattr(gcp_spark, "connector_jar", lambda: "/cache/gcs.jar")
    monkeypatch.setenv(
        "DEBUSSY__GCP__GOOGLE_CLOUD_DEBUSSY",
        json.dumps({"project": "p", "key_path": "/keys/sa.json"}),
    )
    params = local_runner.with_storage(
        {
            "name": "job",
            "main_file_uri": "/pkg/job.py",
            "connection_id": "google_cloud_debussy",
            "args": ["jdbc:mysql://{host}/db", "gs://raw/t/x=1 2"],
            "jar_file_uris": ["/own.jar"],
            "properties": {"spark.hadoop.fs.gs.project.id": "mine"},
        }
    )
    assert params["jar_file_uris"] == ["/cache/gcs.jar", "/own.jar"]
    properties = params["properties"]
    assert properties["spark.hadoop.fs.gs.impl"].endswith("GoogleHadoopFileSystem")
    assert properties["spark.hadoop.fs.gs.auth.type"] == "SERVICE_ACCOUNT_JSON_KEYFILE"
    assert properties["spark.hadoop.fs.gs.auth.service.account.json.keyfile"] == (
        "/keys/sa.json"
    )
    assert properties["spark.hadoop.fs.gs.project.id"] == "mine"  # the pipeline's wins
    # Parquet's vectored reads break on connector/Hadoop pairings: off for local jobs.
    assert properties["spark.hadoop.parquet.hadoop.vectored.io.enabled"] == "false"


def test_local_jobs_use_adc_without_a_key_file(monkeypatch):
    from debussy.provider.cloud.gcp.dataproc import connector as gcp_spark

    monkeypatch.delenv("DEBUSSY__GCP__OTHER", raising=False)
    properties = gcp_spark.hadoop_properties("other")
    assert properties["spark.hadoop.fs.gs.auth.type"] == "APPLICATION_DEFAULT"
    assert "spark.hadoop.fs.gs.auth.service.account.json.keyfile" not in properties


def test_a_storage_root_or_no_cloud_uri_needs_no_connector(tmp_path, monkeypatch):
    params = {"name": "job", "main_file_uri": "/pkg/job.py", "args": ["gs://raw/t"]}
    monkeypatch.setenv(nocloud.STORAGE_ROOT_VARIABLE, str(tmp_path))
    assert local_runner.with_storage(params) is params
    monkeypatch.delenv(nocloud.STORAGE_ROOT_VARIABLE)
    plain = {**params, "args": ["/data/t", "s3x://unknown/t"]}
    assert local_runner.with_storage(plain) is plain


def test_the_connector_is_downloaded_once(tmp_path, monkeypatch):
    from debussy.connections import jars
    from debussy.provider.cloud.gcp.dataproc import connector as gcp_spark

    monkeypatch.setenv("DEBUSSY__LOCAL__HOME", str(tmp_path))
    monkeypatch.delenv(gcp_spark.CONNECTOR_JAR_VARIABLE, raising=False)
    downloads = []

    def fake_download(url, path):
        downloads.append(url)
        Path(path).write_bytes(b"jar")

    monkeypatch.setattr(jars.urllib.request, "urlretrieve", fake_download)
    monkeypatch.setattr(
        gcp_spark, "CONNECTOR_SHA256", hashlib.sha256(b"jar").hexdigest()
    )
    first = gcp_spark.connector_jar()
    assert gcp_spark.connector_jar() == first
    assert downloads == [gcp_spark.CONNECTOR_URL]
    assert first == str(tmp_path / "cache/jars" / Path(gcp_spark.CONNECTOR_URL).name)
    monkeypatch.setenv(gcp_spark.CONNECTOR_JAR_VARIABLE, "/own/gcs.jar")
    assert gcp_spark.connector_jar() == "/own/gcs.jar"


def test_local_jobs_on_abfss_pass_secrets_in_the_environment(monkeypatch):
    from debussy.provider.cloud.azure import spark as azure_spark

    monkeypatch.delenv(nocloud.STORAGE_ROOT_VARIABLE, raising=False)
    monkeypatch.setattr(azure_spark, "hadoop_version", lambda: "3.5.0")
    monkeypatch.setenv("DEBUSSY__AZURE__AZ", json.dumps({"account_key": "KEY"}))
    params = local_runner.with_storage(
        {
            "name": "job",
            "main_file_uri": "/pkg/job.py",
            "connection_id": "az",
            "args": ["abfss://lake@acct.dfs.core.windows.net/raw/t"],
            "packages": ["own:pkg:1"],
        }
    )
    assert params["packages"] == ["org.apache.hadoop:hadoop-azure:3.5.0", "own:pkg:1"]
    key = "spark.hadoop.fs.azure.account.key.acct.dfs.core.windows.net"
    assert params["secret_properties"] == {key: "KEY"}
    seen = {}

    def run(args, **kwargs):
        seen["line"] = args
        seen["env"] = kwargs["env"]
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(local_runner, "with_storage", lambda params: params)
    monkeypatch.setattr(local_runner.subprocess, "run", run)
    local_runner.submit(**params, options={"spark_submit": "spark-submit"})
    variable = local_runner.SECRET_PROPERTIES_VARIABLE
    assert json.loads(seen["env"][variable]) == {key: "KEY"}
    assert "KEY" not in " ".join(seen["line"])
    assert "--properties-file" not in seen["line"]


@pytest.mark.parametrize("job", ["rdbms_to_storage", "storage_to_rdbms"])
def test_jobs_set_the_secret_properties_of_their_environment(monkeypatch, job):
    from importlib import import_module

    module = import_module(f"debussy.engine.spark.{job}")
    assert module.SECRET_PROPERTIES_VARIABLE == local_runner.SECRET_PROPERTIES_VARIABLE

    class Builder:
        def __init__(self):
            self.conf = {}

        def config(self, key, value):
            self.conf[key] = value
            return self

    monkeypatch.delenv(module.SECRET_PROPERTIES_VARIABLE, raising=False)
    assert module.with_secret_properties(Builder()).conf == {}
    monkeypatch.setenv(module.SECRET_PROPERTIES_VARIABLE, json.dumps({"k": "v"}))
    assert module.with_secret_properties(Builder()).conf == {"k": "v"}
