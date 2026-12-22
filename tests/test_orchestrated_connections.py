"""The connections of the orchestrator that runs a task (``debussy.connections.orchestrated``)."""

import json
import os
import subprocess
import sys

import pytest

from debussy.connections.orchestrated import SETTINGS, connection_reader
from debussy.registry import orchestrators

TASK = "AIRFLOW_CTX_DAG_ID"


@pytest.fixture(autouse=True)
def outside_a_task(monkeypatch):
    for variable in orchestrators.task_connections():
        monkeypatch.delenv(variable, raising=False)


@pytest.mark.parametrize("kind", ["gcp", "aws", "azure", SETTINGS])
def test_outside_a_task_no_connection_is_the_orchestrators(kind):
    assert connection_reader(kind) is None


@pytest.mark.parametrize("kind", ["gcp", "aws", "azure"])
def test_an_airflow_task_reads_with_the_integration_of_the_kind(monkeypatch, kind):
    pytest.importorskip("airflow.sdk")
    monkeypatch.setenv(TASK, "dag")
    reader = connection_reader(kind)
    assert reader.__module__ == f"debussy.orchestrator.airflow.integrations.{kind}"


def test_a_kind_the_orchestrator_does_not_keep_has_no_reader(monkeypatch):
    pytest.importorskip("airflow.sdk")
    monkeypatch.setenv(TASK, "dag")
    assert connection_reader("nosuchcloud") is None


def test_the_provider_uses_its_own_settings_when_there_is_no_reader(monkeypatch):
    from debussy.provider.cloud.aws import credentials

    boto3 = pytest.importorskip("boto3")
    monkeypatch.setenv(TASK, "dag")
    monkeypatch.setattr(credentials, "connection_reader", lambda kind: None)
    monkeypatch.setenv("DEBUSSY__AWS__LAKE", json.dumps({"region_name": "us-east-1"}))
    session, endpoint_url = credentials.session("lake")
    assert isinstance(session, boto3.Session)
    assert session.region_name == "us-east-1"
    assert endpoint_url is None


def test_actian_reads_the_connection_of_an_airflow_task(monkeypatch):
    pytest.importorskip("airflow.sdk")
    from debussy.provider.platform.actian.data_platform import sql

    connection = {
        "conn_type": "generic",
        "host": "db.example.com",
        "login": "user",
        "password": "password",
        "schema": "lake",
        "extra": {"driver": "jdbc"},
    }
    monkeypatch.setenv("AIRFLOW_CONN_ACTIAN_TEST", json.dumps(connection))

    with pytest.raises(ValueError, match="is not set"):
        sql.settings("actian_test")

    monkeypatch.setenv(TASK, "dag")
    settings = sql.settings("actian_test")
    assert settings["host"] == "db.example.com"
    assert settings["user"] == "user"
    assert settings["database"] == "lake"
    assert settings["driver"] == "jdbc"


def test_a_function_that_imports_only_the_provider_finds_the_connection(tmp_path):
    """A task's own Python function: nothing imported the orchestrator before."""
    pytest.importorskip("airflow.sdk")
    pytest.importorskip("boto3")
    script = (
        "import os, sys\n"
        "from debussy.provider.cloud.aws import credentials\n"
        "assert not any(m.startswith('debussy.orchestrator') for m in sys.modules)\n"
        "session, _ = credentials.session('lake')\n"
        "assert session.region_name == 'sa-east-1', session.region_name\n"
    )
    connection = {
        "conn_type": "aws",
        "login": "key",
        "password": "secret",
        "extra": {"region_name": "sa-east-1"},
    }
    result = subprocess.run(
        [sys.executable, "-c", script],
        env={
            **os.environ,
            TASK: "dag",
            "AIRFLOW_HOME": str(tmp_path),
            "AIRFLOW_CONN_LAKE": json.dumps(connection),
        },
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("conn_id", "region"), [("lake", "sa-east-1"), (None, "us-east-1")]
)
def test_aws_uses_the_connection_of_an_airflow_task(monkeypatch, conn_id, region):
    pytest.importorskip("airflow.sdk")
    pytest.importorskip("boto3")
    from debussy.provider.cloud.aws import credentials

    for name, name_region in (("LAKE", "sa-east-1"), ("AWS_DEFAULT", "us-east-1")):
        connection = {"conn_type": "aws", "extra": {"region_name": name_region}}
        monkeypatch.setenv(f"AIRFLOW_CONN_{name}", json.dumps(connection))
    monkeypatch.setenv(TASK, "dag")

    session, _ = credentials.session(conn_id)

    assert session.region_name == region


def test_the_settings_of_a_source_are_the_secrets_or_the_connections(monkeypatch):
    pytest.importorskip("airflow.sdk")
    from debussy.orchestrator.airflow import connections

    monkeypatch.setenv("SOURCE", json.dumps({"host": "secret.example.com"}))
    monkeypatch.setenv(
        "AIRFLOW_CONN_SOURCE",
        json.dumps({"conn_type": "sqlite", "host": "/data/source.db"}),
    )

    assert connections.source_settings("env:SOURCE", None) == {
        "host": "secret.example.com"
    }
    assert connections.source_settings("source", None) == {
        "type": "sqlite",
        "host": "/data/source.db",
        "path": "/data/source.db",
    }


def test_a_secret_is_an_airflow_connection_only_while_the_task_uses_it(monkeypatch):
    sdk = pytest.importorskip("airflow.sdk")
    from debussy.orchestrator.airflow import connections

    settings = {"host": "db.example.com", "port": "5432", "user": "reader"}
    monkeypatch.setenv("SOURCE", json.dumps(settings))
    before = dict(os.environ)

    with connections.airflow_conn_id(
        "env:SOURCE", "postgresql", "sakila", None
    ) as found:
        conn_id, read = found
        connection = sdk.BaseHook.get_connection(conn_id)

    assert read == settings
    assert connection.conn_type == "postgres"
    assert (connection.host, connection.port) == ("db.example.com", 5432)
    assert (connection.login, connection.schema) == ("reader", "sakila")
    assert dict(os.environ) == before


def test_the_id_of_an_airflow_connection_is_used_as_it_is():
    pytest.importorskip("airflow.sdk")
    from debussy.orchestrator.airflow import connections

    with connections.airflow_conn_id("source", "mysql", "sakila", None) as found:
        assert found == ("source", None)
