"""Azure connections: the credentials of local runs, and the hooks used on Airflow.

The hooks are specs of the Microsoft Azure provider's classes, so a call with an argument
they do not take fails.
"""

import json
from unittest import mock

import pytest

from debussy.orchestrator.airflow.integrations import azure as airflow
from debussy.provider.cloud.azure import credentials
from debussy.provider.cloud.azure import storage as adls

VARIABLE = "DEBUSSY__AZURE__AZURE_DEBUSSY"
URI = "abfss://lake@acct.dfs.core.windows.net/raw/film.csv"


@pytest.fixture(autouse=True)
def outside_airflow(monkeypatch):
    monkeypatch.delenv("AIRFLOW_CTX_DAG_ID", raising=False)
    monkeypatch.delenv(VARIABLE, raising=False)


@pytest.fixture
def adls_hook(monkeypatch):
    """The hook class of the ``adls`` connections, replaced by a spec."""
    data_lake = pytest.importorskip(
        "airflow.providers.microsoft.azure.hooks.data_lake",
        reason="needs the Microsoft Azure provider",
    )
    hook = mock.create_autospec(data_lake.AzureDataLakeStorageV2Hook)
    monkeypatch.setattr(data_lake, "AzureDataLakeStorageV2Hook", hook)
    return hook


@pytest.fixture
def wasb_hook(monkeypatch):
    """The hook class of the ``wasb`` connections, replaced by a spec."""
    wasb = pytest.importorskip(
        "airflow.providers.microsoft.azure.hooks.wasb",
        reason="needs the Microsoft Azure provider",
    )
    hook = mock.create_autospec(wasb.WasbHook)
    monkeypatch.setattr(wasb, "WasbHook", hook)
    return hook


# Local runs: DEBUSSY__AZURE__<CONN_ID>


def test_settings_come_from_the_variable_of_the_connection(monkeypatch):
    assert credentials.azure_settings("azure-debussy") == credentials.AzureSettings()
    monkeypatch.setenv(VARIABLE, json.dumps({"account_key": "KEY"}))
    assert credentials.azure_settings("azure-debussy").account_key == "KEY"
    monkeypatch.setenv(
        "DEBUSSY__AZURE__AZURE_DATA_LAKE_DEFAULT", json.dumps({"sas_token": "SAS"})
    )
    assert credentials.azure_settings(None) == credentials.AzureSettings(
        sas_token="SAS"
    )


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("account_key=KEY", "must be a JSON object"),
        ('["account_key"]', "accepts account_key, sas_token"),
        ('{"key": "KEY"}', r"accepts .*; got \['key'\]"),
    ],
)
def test_a_wrong_variable_is_an_error_that_names_it(monkeypatch, value, message):
    monkeypatch.setenv(VARIABLE, value)
    with pytest.raises(ValueError, match=f"{VARIABLE} {message}"):
        credentials.azure_settings("azure_debussy")


def test_an_account_key_wins_over_a_sas_token():
    settings = credentials.AzureSettings
    assert credentials.credential(settings(account_key="KEY", sas_token="SAS")) == "KEY"
    assert credentials.credential(settings(sas_token="SAS")) == "SAS"


def test_a_service_principal_and_the_default_credential(monkeypatch):
    identity = pytest.importorskip("azure.identity")
    principal = mock.create_autospec(identity.ClientSecretCredential)
    default = mock.create_autospec(identity.DefaultAzureCredential)
    monkeypatch.setattr(identity, "ClientSecretCredential", principal)
    monkeypatch.setattr(identity, "DefaultAzureCredential", default)

    settings = credentials.AzureSettings(
        tenant_id="tenant", client_id="client", client_secret="secret"
    )
    assert credentials.credential(settings) is principal.return_value
    principal.assert_called_once_with("tenant", "client", "secret")
    default.assert_not_called()

    assert credentials.credential(credentials.AzureSettings()) is default.return_value


def test_the_client_of_a_local_run_uses_the_variable(monkeypatch):
    datalake = pytest.importorskip("azure.storage.filedatalake")
    client = mock.create_autospec(datalake.DataLakeServiceClient)
    monkeypatch.setattr(datalake, "DataLakeServiceClient", client)
    monkeypatch.setenv(VARIABLE, json.dumps({"account_key": "KEY"}))

    found = credentials.service_client("acct", "azure_debussy")

    assert found is client.return_value
    client.assert_called_once_with(
        account_url="https://acct.dfs.core.windows.net", credential="KEY"
    )


# Inside an Airflow task: the Airflow connection


@pytest.mark.parametrize(
    ("conn_id", "used"),
    [("azure_debussy", "azure_debussy"), (None, "azure_data_lake_default")],
)
def test_the_client_inside_an_airflow_task_is_the_connections(
    monkeypatch, adls_hook, conn_id, used
):
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag")
    monkeypatch.setenv(VARIABLE, json.dumps({"account_key": "KEY"}))

    found = credentials.service_client("acct", conn_id)

    adls_hook.assert_called_once_with(adls_conn_id=used)
    assert found is adls_hook.return_value.get_conn.return_value


def test_adls_files_are_copied_with_the_hook(adls_hook, tmp_path):
    hook = adls_hook.return_value
    file_client = hook.get_file_system.return_value.get_file_client
    file_client.return_value.download_file.return_value.readinto.side_effect = (
        lambda file: file.write(b"id\n1\n")
    )
    local = tmp_path / "film.csv"

    airflow.adls_download(URI, str(local), "azure_debussy")

    assert local.read_bytes() == b"id\n1\n"
    hook.get_file_system.assert_called_once_with("lake")
    file_client.assert_called_once_with("raw/film.csv")

    airflow.adls_upload(str(local), URI, "azure_debussy")

    hook.upload_file.assert_called_once_with(
        "lake", "raw/film.csv", str(local), overwrite=True
    )
    assert adls_hook.call_args_list == [mock.call(adls_conn_id="azure_debussy")] * 2


def test_blobs_are_copied_with_the_hook(wasb_hook):
    uri = "wasbs://lake@acct.blob.core.windows.net/raw/film.csv"

    airflow.azure_blob_download(uri, "/tmp/film.csv", "wasb_conn")
    airflow.azure_blob_upload("/tmp/film.csv", uri, "wasb_conn")

    hook = wasb_hook.return_value
    hook.get_file.assert_called_once_with("/tmp/film.csv", "lake", "raw/film.csv")
    hook.load_file.assert_called_once_with(
        "/tmp/film.csv", "lake", "raw/film.csv", overwrite=True
    )
    assert wasb_hook.call_args_list == [mock.call(wasb_conn_id="wasb_conn")] * 2


def test_the_other_adls_operations_are_the_ones_of_local_runs(monkeypatch):
    for name in ("download", "list_objects", "replace_prefix", "delete_prefix"):
        monkeypatch.setattr(adls, name, mock.create_autospec(getattr(adls, name)))

    assert airflow.adls_read(URI, "conn") is adls.download.return_value
    assert airflow.adls_list(f"{URI}*", "conn") is adls.list_objects.return_value
    replaced = airflow.adls_replace_directory(URI, "part.csv", b"data", "conn")
    airflow.adls_delete_directory(URI, "conn")

    assert replaced is adls.replace_prefix.return_value
    adls.download.assert_called_once_with(URI, "conn")
    adls.list_objects.assert_called_once_with(f"{URI}*", "conn")
    adls.replace_prefix.assert_called_once_with(URI, "part.csv", b"data", "conn")
    adls.delete_prefix.assert_called_once_with(URI, "conn")


@pytest.mark.parametrize(
    ("uri", "message"),
    [
        ("gs://lake/raw/film.csv", "Expected a wasbs:// or abfss:// URI"),
        ("abfss://lake@acct.dfs.core.windows.net/", "must name a container and a path"),
    ],
)
def test_a_uri_that_is_no_azure_file_is_an_error(uri, message):
    with pytest.raises(ValueError, match=message):
        airflow.container_and_path(uri)
