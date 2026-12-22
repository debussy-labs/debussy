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
    for variable in orchestrators.TASK_CONNECTIONS:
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
