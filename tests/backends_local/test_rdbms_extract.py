"""RDBMS ingestion with the pandas extraction engine."""

import hashlib
import json
import sqlite3
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import inject
import pandas as pd
import pyarrow.parquet as pq
import pytest

from debussy.backends.local import LocalWorkflowService, gcp, run_plan, validate_plan
from debussy.core.pipelines import build_workflow, load_yaml_pipeline
from debussy.core.tasks import RunContext
from debussy.pipeline.data_ingestion import rdbms_extract
from debussy.pipeline.data_ingestion.config.rdbms_data_ingestion import (
    ConfigRdbmsDataIngestion,
)
from tests.backends_local.test_gcp import FakeBigQuery

REPO_ROOT = Path(__file__).resolve().parents[2]
PIPELINE = REPO_ROOT / "tests/resource/sqlite_ingestion/composition.yaml"
ENVIRONMENT = REPO_ROOT / "examples/environment.yaml"


@pytest.fixture
def sakila(tmp_path, monkeypatch):
    """A SQLite database with a film_actor table, and the connection secret
    the fixture pipeline reads."""
    path = tmp_path / "sakila.db"
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE film_actor (actor_id INT, film_id INT, last_update TEXT)"
        )
        connection.executemany(
            "INSERT INTO film_actor VALUES (?, ?, ?)",
            [
                (1, 10, "2006-02-15 04:05:03"),
                (2, None, "2006-02-15 10:00:00"),
                (3, 30, "2006-02-16 00:00:00"),
            ],
        )
    monkeypatch.setenv("SQLITE_SAKILA_CONNECTION", json.dumps({"path": str(path)}))
    return path


def load_pipeline(monkeypatch):
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(REPO_ROOT))
    return load_yaml_pipeline(PIPELINE, ENVIRONMENT)


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
def test_engine_defaults_to_pandas_without_dataproc_config(monkeypatch):
    config, _ = load_pipeline(monkeypatch)
    assert config.extraction_engine == "pandas"
    assert config.dataproc_config is None


def test_engine_defaults_to_dataproc_with_dataproc_config(monkeypatch):
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(REPO_ROOT))
    config, _ = load_yaml_pipeline(
        REPO_ROOT / "examples/data_ingestion/mysql_sakila_ingestion_serverless"
        "/composition.yaml",
        ENVIRONMENT,
    )
    assert config.extraction_engine == "dataproc"
    assert config.dataproc_config["type"] == "serverless"
    assert config.dataproc_config["pyspark_script"].endswith(".py")


def test_engine_choice_is_checked(monkeypatch):
    config, _ = load_pipeline(monkeypatch)
    fields = {**config.__dict__, "extraction_engine": "spark"}
    with pytest.raises(ValueError, match="Invalid extraction_engine 'spark'"):
        ConfigRdbmsDataIngestion(**fields)
    fields["extraction_engine"] = "dataproc"
    with pytest.raises(ValueError, match="needs dataproc_config"):
        ConfigRdbmsDataIngestion(**fields)
    # pandas may be chosen even when a Dataproc config is present.
    fields.update(extraction_engine="pandas", dataproc_config={"subnet": "s"})
    assert ConfigRdbmsDataIngestion(**fields).extraction_engine == "pandas"


def plan_with(monkeypatch, **fields):
    config, composition_cls = load_pipeline(monkeypatch)
    config = ConfigRdbmsDataIngestion(**{**config.__dict__, **fields})
    try:
        return build_workflow(config, composition_cls, LocalWorkflowService())
    finally:
        inject.clear()


def extract_task(plan):
    return next(t for t in plan.tasks.values() if "rdbms_to_raw_vault" in t.id)


def test_every_source_type_runs_with_pandas(monkeypatch):
    for source_type in ("MySQL", "mssql", "postgresql", "sqlite", "oracle"):
        plan = plan_with(monkeypatch, source_type=source_type)
        assert extract_task(plan).spec.action is rdbms_extract.rdbms_to_parquet


def test_dataproc_uses_the_jdbc_driver_of_the_source(monkeypatch):
    dataproc = {
        "extraction_engine": "dataproc",
        "dataproc_config": {
            "type": "serverless",
            "pyspark_script": "gs://b/s.py",
            "subnet": "s",
        },
    }
    plan = plan_with(monkeypatch, source_type="MSSQL", **dataproc)
    rendered = json.dumps(
        [task.spec.params for task in plan.tasks.values()], default=str
    )
    assert "com.microsoft.sqlserver.jdbc.SQLServerDriver" in rendered
    assert "jdbc:sqlserver://{host}:{port};databaseName=sakila" in rendered
    with pytest.raises(ValueError, match="does not support source_type 'sqlite'"):
        plan_with(monkeypatch, **dataproc)


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------
def test_read_secret_from_env_and_file(tmp_path, monkeypatch):
    monkeypatch.setenv("SOURCE", '{"host": "db"}')
    assert rdbms_extract.read_secret("env:SOURCE") == {"host": "db"}
    secret = tmp_path / "secret.json"
    secret.write_text('{"host": "file"}')
    assert rdbms_extract.read_secret(f"file:{secret}") == {"host": "file"}

    with pytest.raises(ValueError, match="MISSING is not set"):
        rdbms_extract.read_secret("env:MISSING")
    monkeypatch.setenv("SOURCE", "[1]")
    with pytest.raises(ValueError, match="must be a JSON object"):
        rdbms_extract.read_secret("env:SOURCE")
    monkeypatch.setenv("SOURCE", "host=db")
    with pytest.raises(ValueError, match="is not JSON"):
        rdbms_extract.read_secret("env:SOURCE")
    with pytest.raises(ValueError, match="Unsupported secret"):
        rdbms_extract.read_secret("vault://x")


def test_read_secret_from_secret_manager(monkeypatch):
    calls = []

    class FakeSecretManager:
        def __init__(self, credentials):
            calls.append(credentials)

        def access_secret_version(self, name):
            calls.append(name)
            return SimpleNamespace(payload=SimpleNamespace(data=b'{"user": "u"}'))

    from google.cloud import secretmanager

    monkeypatch.setattr(secretmanager, "SecretManagerServiceClient", FakeSecretManager)
    monkeypatch.setattr(gcp, "credentials", lambda settings: ("creds", "proj"))

    secret = rdbms_extract.read_secret("projects/p/secrets/s", gcp_conn_id="conn")

    assert secret == {"user": "u"}
    assert calls == ["creds", "projects/p/secrets/s/versions/latest"]


def test_connection_url():
    url = rdbms_extract.connection_url(
        "MySQL",
        {"host": "db", "port": "3306", "user": "u", "password": "p@ss"},
        "sakila",
    )
    assert url.drivername == "mysql+pymysql"
    assert (url.host, url.port, url.username, url.password, url.database) == (
        "db",
        3306,
        "u",
        "p@ss",
        "sakila",
    )

    url = rdbms_extract.connection_url(
        "postgresql", {"host": "db", "database": "other", "driver": "x+y"}, "sakila"
    )
    assert (url.drivername, url.database, url.port) == ("x+y", "other", None)

    url = rdbms_extract.connection_url("sqlite", {"path": "/data/s.db"}, "sakila")
    assert str(url) == "sqlite:////data/s.db"
    url = rdbms_extract.connection_url("oracle", {"url": "sqlite://"}, "sakila")
    assert str(url) == "sqlite://"
    with pytest.raises(ValueError, match="No default driver for source_type 'db2'"):
        rdbms_extract.connection_url("db2", {}, "sakila")


# ---------------------------------------------------------------------------
# Transform and write
# ---------------------------------------------------------------------------
def md5(text):
    return hashlib.md5(text.encode()).hexdigest()


def test_hash_key_concatenates_non_null_values():
    frame = pd.DataFrame(
        {"id": [1, 2], "name": ["a", None], "at": ["2006-02-15 04:05:03", "x"]}
    )
    keys = rdbms_extract.with_hash_key(frame)["_hash_key"].tolist()
    assert keys == [md5("1a2006-02-15 04:05:03"), md5("2x")]
    assert "_hash_key" not in frame


def test_write_parquet_replaces_a_local_directory(tmp_path):
    output = tmp_path / "raw/_load_flag=incr"
    output.mkdir(parents=True)
    (output / "old.parquet").write_text("stale")

    path = rdbms_extract.write_parquet(pd.DataFrame({"a": [1]}), f"{output}/")

    assert Path(path) == output / "part-00000.parquet"
    assert sorted(p.name for p in output.iterdir()) == ["part-00000.parquet"]
    assert pq.read_table(path).to_pydict() == {"a": [1]}
    with pytest.raises(ValueError, match="Unsupported output"):
        rdbms_extract.write_parquet(pd.DataFrame({"a": [1]}), "s3://bucket/x")


def test_write_parquet_replaces_a_storage_prefix(monkeypatch):
    deleted, uploaded = [], {}

    class FakeBlob:
        def __init__(self, name):
            self.name = name

        def delete(self):
            deleted.append(self.name)

        def upload_from_string(self, data, content_type):
            uploaded[self.name] = data

    class FakeBucket:
        def __init__(self, name):
            self.name = name

        def blob(self, name):
            return FakeBlob(name)

    class FakeClient:
        def __init__(self, project, credentials):
            assert (project, credentials) == ("proj", "creds")

        def bucket(self, name):
            return FakeBucket(name)

        def list_blobs(self, bucket, prefix):
            assert (bucket.name, prefix) == ("raw", "sqlite/sakila/x=1/")
            return [FakeBlob("sqlite/sakila/x=1/part-0.parquet")]

    from google.cloud import storage

    monkeypatch.setattr(storage, "Client", FakeClient)
    monkeypatch.setattr(gcp, "credentials", lambda settings: ("creds", "proj"))

    path = rdbms_extract.write_parquet(
        pd.DataFrame({"a": [1]}), "gs://raw/sqlite/sakila/x=1", gcp_conn_id="conn"
    )

    assert path == "gs://raw/sqlite/sakila/x=1/part-00000.parquet"
    assert deleted == ["sqlite/sakila/x=1/part-0.parquet"]
    assert list(uploaded) == ["sqlite/sakila/x=1/part-00000.parquet"]


def test_rdbms_to_parquet_extracts_a_query(sakila, tmp_path):
    result = rdbms_extract.rdbms_to_parquet(
        source_type="sqlite",
        secret_uri="env:SQLITE_SAKILA_CONNECTION",
        database="sakila",
        query="SELECT * FROM film_actor WHERE last_update < '2006-02-16'",
        output_uri=str(tmp_path / "out"),
    )

    assert result == {"rows": 2, "path": str(tmp_path / "out/part-00000.parquet")}
    table = pq.read_table(result["path"]).to_pydict()
    assert table["actor_id"] == [1, 2]
    assert table["_hash_key"][1] == md5("22006-02-15 10:00:00")


# ---------------------------------------------------------------------------
# The pipeline
# ---------------------------------------------------------------------------
def test_pandas_pipeline_plan(monkeypatch):
    config, composition_cls = load_pipeline(monkeypatch)
    plan = build_workflow(config, composition_cls, LocalWorkflowService())
    inject.clear()

    assert validate_plan(plan) == []
    extract = next(
        t for t in plan.tasks.values() if t.id.endswith("rdbms_to_raw_vault")
    )
    assert extract.spec.action is rdbms_extract.rdbms_to_parquet
    assert extract.spec.templated == {"query", "output_uri"}
    assert extract.spec.params["output_uri"].startswith(
        "gs://dotz-datalake-dev-l2-raw-vault/sqlite/sakila/film_actor/_load_flag=incr"
    )
    assert not any(
        "dataproc" in task.spec.action
        for task in plan.tasks.values()
        if isinstance(task.spec.action, str)
    )


def test_run_the_pandas_pipeline_end_to_end(sakila, monkeypatch):
    clients, uploads = [], []
    monkeypatch.setattr(
        gcp,
        "bigquery_client",
        lambda gcp_conn_id=None, project=None, location=None: (
            clients.append(FakeBigQuery(project or "proj", location)) or clients[-1]
        ),
    )
    monkeypatch.setattr(
        rdbms_extract,
        "_upload",
        lambda data, uri, conn: uploads.append((data, uri)) or uri,
    )
    config, composition_cls = load_pipeline(monkeypatch)
    plan = build_workflow(config, composition_cls, LocalWorkflowService())
    inject.clear()

    run = run_plan(
        plan,
        RunContext(
            logical_date=datetime(2006, 2, 15),
            data_interval_end=datetime(2006, 2, 16),
        ),
    )

    assert run.succeeded, [task.error for task in run.tasks]
    extract = next(t for t in run.tasks if t.task_id.endswith("rdbms_to_raw_vault"))
    assert extract.result["rows"] == 2  # only the rows of 2006-02-15
    [(data, uri)] = uploads
    assert uri == (
        "gs://dotz-datalake-dev-l2-raw-vault/sqlite/sakila/film_actor/"
        "_load_flag=incr/_ts_window_start=2006-02-15 00:00:00/"
        "_ts_logical=2006-02-15 00:00:00+0000"
    )
    jobs = [job for client in clients for job in client.jobs]
    assert [next(iter(job)) for job in jobs] == ["load"]
