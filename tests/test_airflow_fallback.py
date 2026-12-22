"""Cloud actions fall back to their local implementation on Airflow when the
provider operator cannot be used."""

import datetime as dt
import json
import logging
import subprocess
import sys

import pytest

pytest.importorskip("airflow")

from airflow.sdk import DAG, TaskGroup

from debussy.core.contracts.tasks import TaskSpec
from debussy.orchestrator.airflow import storages
from debussy.orchestrator.airflow.tasks import (
    actions as operator_actions,
)
from debussy.orchestrator.airflow.tasks.build import build_task
from debussy.orchestrator.airflow.tasks.fallback import (
    USE_PROVIDER_OPERATORS_VARIABLE,
    DebussyActionOperator,
)
from debussy.orchestrator.local.actions import actions as local_registry

SPEC = TaskSpec(
    name="query",
    action="bigquery.insert_job",
    params={
        "configuration": {"query": {"query": "select '{{ ds }}'"}},
        "gcp_conn_id": "c",
        "location": "US",
    },
    templated={"configuration"},
    retries=2,
)


def _build(spec=SPEC):
    dag = DAG(dag_id="fallback", schedule=None, start_date=dt.datetime(2026, 1, 1))
    return build_task(spec, dag=dag, task_group=TaskGroup(group_id="Motif", dag=dag))


@pytest.fixture
def local_insert_job(monkeypatch):
    calls = []

    def insert_job(**params):
        calls.append(params)
        return "job-1"

    monkeypatch.setitem(local_registry._actions, "bigquery.insert_job", insert_job)
    return calls


def test_the_provider_operator_is_the_default():
    assert type(_build()).__name__ == "BigQueryInsertJobOperator"


def test_the_setting_forces_the_local_implementation(
    monkeypatch, local_insert_job, caplog
):
    monkeypatch.setenv(USE_PROVIDER_OPERATORS_VARIABLE, "false")
    with caplog.at_level(logging.WARNING):
        operator = _build()
    assert isinstance(operator, DebussyActionOperator)
    assert operator.task_id == "Motif.query"
    assert operator.retries == 2
    assert f"{USE_PROVIDER_OPERATORS_VARIABLE} is false" in caplog.text

    operator.render_template_fields({"ds": "2026-01-02"})
    assert operator.execute({}) == "job-1"
    assert local_insert_job == [
        {
            "configuration": {"query": {"query": "select '2026-01-02'"}},
            "gcp_conn_id": "c",
            "location": "US",
        }
    ]


def test_a_missing_provider_falls_back_with_a_warning(monkeypatch, caplog):
    def missing(path):
        raise ModuleNotFoundError(
            "No module named 'airflow.providers.google'",
            name="airflow.providers.google",
        )

    monkeypatch.setattr(operator_actions, "_import", missing)
    with caplog.at_level(logging.WARNING):
        operator = _build()
    assert isinstance(operator, DebussyActionOperator)
    assert "apache-airflow-providers-google is not installed" in caplog.text
    assert 'pip install "debussy[airflow-gcp]"' in caplog.text


def test_other_import_errors_are_not_hidden(monkeypatch):
    def broken(path):
        raise ModuleNotFoundError("No module named 'yaml'", name="yaml")

    monkeypatch.setattr(operator_actions, "_import", broken)
    with pytest.raises(ModuleNotFoundError, match="yaml"):
        _build()


def test_an_action_without_a_local_implementation_fails_when_built(monkeypatch):
    monkeypatch.setenv(USE_PROVIDER_OPERATORS_VARIABLE, "false")
    monkeypatch.delitem(local_registry._actions, "bigquery.insert_job")
    with pytest.raises(Exception, match="bigquery.insert_job"):
        _build()


@pytest.mark.parametrize(
    ("module", "package"),
    [
        ("airflow.providers.google.cloud.operators.bigquery", "google"),
        ("airflow.providers.amazon.aws.transfers.gcs_to_s3", "amazon"),
        ("airflow.providers.microsoft.azure.hooks.wasb", "microsoft-azure"),
        ("airflow.providers.sftp.hooks.sftp", "sftp"),
    ],
)
def test_the_warning_names_the_provider_package(module, package):
    assert operator_actions.provider_package(module, "default") == (
        f"apache-airflow-providers-{package}"
    )


def test_the_airflow_core_builds_cloud_actions_without_the_google_provider():
    """The orchestrator package holds no cloud code: with the Google provider
    blocked, it imports and a BigQuery action gets the fallback operator."""
    script = (
        "import os, sys, datetime as dt\n"
        "os.environ['DEBUSSY__WAREHOUSE'] = 'bigquery'\n"
        "for name in ('cloud', 'common'):\n"
        "    sys.modules['airflow.providers.google.' + name] = None\n"
        "from airflow.sdk import DAG\n"
        "from debussy.core.contracts.tasks import TaskSpec\n"
        "from debussy.orchestrator.airflow.tasks.build import build_task\n"
        "from debussy.orchestrator.airflow.integrations import gcp\n"
        "assert not gcp.HAS_GOOGLE_PROVIDER\n"
        "dag = DAG(dag_id='d', schedule=None, start_date=dt.datetime(2026, 1, 1))\n"
        "spec = TaskSpec(name='q', action='bigquery.insert_job',\n"
        "                params={'configuration': {}, 'gcp_conn_id': 'c'})\n"
        "print(type(build_task(spec, dag=dag)).__name__)\n"
        "spec = TaskSpec(name='w', action='warehouse.query',\n"
        "                params={'sql': 'select 1'})\n"
        "operator = build_task(spec, dag=dag)\n"
        "print(type(operator).__name__, operator.action)\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    # Warnings go to stdout too: keep the printed lines only.
    lines = [line for line in result.stdout.splitlines() if line.startswith("Debussy")]
    assert lines[-2] == "DebussyActionOperator"
    # A warehouse action falls back to its own local action, not to BigQuery's.
    assert lines[-1] == "DebussyActionOperator warehouse.query"
    assert "apache-airflow-providers-google is not installed" in (
        result.stdout + result.stderr
    )


# ---------------------------------------------------------------------------
# Storages
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("gs://bucket/a.parquet", "gcs"),
        ("s3://bucket/a.parquet", "s3"),
        ("wasbs://box@acct.blob.core.windows.net/a", "azure_blob"),
        ("abfss://lake@acct.dfs.core.windows.net/a", "adls"),
        ("/tmp/a.parquet", "local"),
        ("file:///tmp/a.parquet", "local"),
    ],
)
def test_the_storage_is_picked_by_the_uri_scheme(uri, expected):
    assert storages.storage_type(uri) == expected


def test_unknown_schemes_are_an_error():
    with pytest.raises(ValueError, match="Unsupported storage"):
        storages.storage_type("ftp://host/a")


def test_reads_fall_back_to_the_client_libraries_without_the_provider(
    monkeypatch, caplog
):
    from debussy.orchestrator.airflow.integrations import gcp
    from debussy.routing import storage

    def missing(uri, conn_id):
        raise ModuleNotFoundError(
            "No module named 'airflow.providers.google'",
            name="airflow.providers.google",
        )

    monkeypatch.setitem(gcp.STORAGES["gcs"], "read", missing)
    monkeypatch.setattr(storage, "read_file", lambda uri, conn_id: b"data")
    with caplog.at_level(logging.WARNING):
        assert storages.read("gs://bucket/a.csv", "c") == b"data"
    assert "apache-airflow-providers-google is not installed" in caplog.text


def test_local_files_are_read_and_replaced(tmp_path):
    path = storages.replace_directory(str(tmp_path / "out"), "a.txt", b"x")
    assert storages.read(path) == b"x"
    assert storages.read(f"file://{path}") == b"x"


# ---------------------------------------------------------------------------
# Credentials of an Airflow connection without the Google provider
# ---------------------------------------------------------------------------
def test_credentials_without_the_provider_come_from_the_connection(monkeypatch):
    from google.oauth2 import service_account

    from debussy.orchestrator.airflow.integrations import gcp

    class Connection:
        extra_dejson = {
            "project": "proj",
            "keyfile_dict": json.dumps({"type": "service_account"}),
        }

    class Hook:
        @staticmethod
        def get_connection(conn_id):
            assert conn_id == "gcp"
            return Connection()

    monkeypatch.setattr("airflow.sdk.BaseHook", Hook)
    monkeypatch.setattr(
        service_account.Credentials,
        "from_service_account_info",
        classmethod(lambda cls, info, scopes: ("key", info["type"])),
    )
    creds, project = gcp._connection_credentials_without_provider("gcp")
    assert creds == ("key", "service_account")
    assert project == "proj"


def test_credentials_without_a_key_use_application_default(monkeypatch):
    import google.auth

    from debussy.orchestrator.airflow.integrations import gcp

    class Connection:
        extra_dejson = {"extra__google_cloud_platform__project": "legacy"}

    monkeypatch.setattr(
        "airflow.sdk.BaseHook",
        type("Hook", (), {"get_connection": staticmethod(lambda c: Connection())}),
    )
    monkeypatch.setattr(google.auth, "default", lambda scopes: ("adc", "adc-proj"))
    assert gcp._connection_credentials_without_provider("gcp") == ("adc", "legacy")


def test_credentials_from_a_key_file_without_the_google_provider(monkeypatch):
    """No Google provider: the credentials come from the connection's extras."""
    from google.oauth2 import service_account

    from debussy.orchestrator.airflow.integrations import gcp

    class Connection:
        extra_dejson = {"key_path": "~/key.json"}

    class Credentials:
        project_id = "key-proj"

    paths = []

    def from_file(cls, path, scopes):
        paths.append(path)
        return Credentials()

    monkeypatch.setenv("HOME", "/home/airflow")
    monkeypatch.setitem(
        sys.modules, "airflow.providers.google.common.hooks.base_google", None
    )
    monkeypatch.setattr(
        "airflow.sdk.BaseHook",
        type("Hook", (), {"get_connection": staticmethod(lambda c: Connection())}),
    )
    monkeypatch.setattr(
        service_account.Credentials, "from_service_account_file", classmethod(from_file)
    )
    creds, project = gcp.connection_credentials("gcp")
    assert isinstance(creds, Credentials)
    assert project == "key-proj"
    assert paths == ["/home/airflow/key.json"]


def test_the_fallback_names_the_extra_of_a_missing_client_library(monkeypatch):
    """Without the client libraries, the task says which extra to install."""
    from debussy.orchestrator.airflow.tasks import fallback

    def needs_google(**params):
        raise ModuleNotFoundError("No module named 'google'", name="google")

    operator = fallback.DebussyActionOperator(
        task_id="t", action="warehouse.query", action_params={}
    )
    monkeypatch.setattr(operator, "_implementation", lambda: needs_google)
    with pytest.raises(ModuleNotFoundError, match=r'pip install "debussy\[gcp\]"'):
        operator.execute({})


def test_local_files_are_listed_and_copied_and_their_folder_deleted(tmp_path):
    folder = tmp_path / "out"
    path = storages.replace_directory(str(folder), "a.txt", b"x")
    assert storages.list_files(f"{folder}/*.txt") == [path]
    storages.download(path, str(tmp_path / "copy.txt"))
    assert (tmp_path / "copy.txt").read_bytes() == b"x"
    storages.delete_directory(str(folder))
    assert not folder.exists()
