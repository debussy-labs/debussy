"""Azure: ADLS Gen2 storage on a fake client, URIs, credentials, Spark and
the platform."""

import json
import os
from types import SimpleNamespace
from unittest import mock

import pytest

from debussy.core.config.environment import ConfigEnvironment, EnvironmentConfigError
from debussy.provider.cloud.azure import spark, uris
from debussy.provider.cloud.azure import storage as adls
from debussy.routing import storage

LAYERS = {
    "raw": {"raw_vault_bucket": "lake/raw_vault", "raw_dataset": "raw"},
    "clean": {"trusted_dataset": "trusted"},
    "reverse_etl": {
        "reverse_etl_dataset": "reverse_etl",
        "temp_dataset": "temp",
        "reverse_etl_bucket": "lake/reverse_etl",
    },
}
AZURE = {"type": "azure", "connection_id": "azure_debussy", "account": "acct"}
BASE = "abfss://lake@acct.dfs.core.windows.net"


class FakeDataLake:
    """The calls of ``debussy.provider.cloud.azure.storage``, in memory:
    files by (container, path), folders by (container, path)."""

    def __init__(self):
        self.files: dict[tuple[str, str], bytes] = {}
        self.folders: set[tuple[str, str]] = set()
        self.containers: set[str] = set()

    def get_file_system_client(self, container):
        lake = self

        class FileSystem:
            def exists(self):
                return container in lake.containers

            def create_file_system(self):
                lake.containers.add(container)

            def get_file_client(self, path):
                key = (container, path)
                return SimpleNamespace(
                    exists=lambda: key in lake.files,
                    upload_data=lambda data, overwrite: lake.files.__setitem__(
                        key, data
                    ),
                    download_file=lambda: SimpleNamespace(
                        readall=lambda: lake.files[key],
                        readinto=lambda file: file.write(lake.files[key]),
                    ),
                )

            def get_directory_client(self, path):
                def delete():
                    for found in [k for k in lake.files if k[1].startswith(path + "/")]:
                        del lake.files[found]
                    lake.folders.discard((container, path))

                return SimpleNamespace(
                    exists=lambda: (
                        (container, path) in lake.folders
                        or any(k[1].startswith(path + "/") for k in lake.files)
                    ),
                    delete_directory=delete,
                    create_directory=lambda: lake.folders.add((container, path)),
                )

            def get_paths(self, path, recursive):
                names = sorted(k[1] for k in lake.files if k[0] == container)
                return [
                    SimpleNamespace(name=name, is_directory=False)
                    for name in names
                    if name.rsplit("/", 1)[0] == path
                ]

        return FileSystem()


@pytest.fixture
def lake(monkeypatch):
    fake = FakeDataLake()
    calls = []

    def service_client(account, conn_id):
        calls.append((account, conn_id))
        return fake

    monkeypatch.setattr(adls, "service_client", service_client)
    monkeypatch.delenv("DEBUSSY__NOCLOUD__STORAGE_ROOT", raising=False)
    fake.calls = calls
    return fake


@pytest.fixture(autouse=True)
def restore_environment():
    with mock.patch.dict(os.environ):
        yield


def test_bucket_values_become_abfss_uris():
    platform = SimpleNamespace(options={"account": "acct"})
    assert uris.bucket_uri("lake/raw", platform) == f"{BASE}/raw"
    assert uris.bucket_uri("lake", platform) == BASE
    assert uris.split(f"{BASE}/raw/x.parquet") == ("acct", "lake", "raw/x.parquet")
    with pytest.raises(ValueError, match="platform.account"):
        uris.bucket_uri("lake", SimpleNamespace(options={}))
    with pytest.raises(ValueError, match="abfss://<container>@"):
        uris.split("abfss://lake/raw")


def test_files_through_the_storage_router(lake, tmp_path):
    uri = storage.replace_directory(f"{BASE}/raw/t", "part-0.parquet", b"a", "c1")
    assert uri == f"{BASE}/raw/t/part-0.parquet"
    assert lake.calls[0] == ("acct", "c1")
    lake.files[("lake", "raw/t/part-1.parquet")] = b"b"
    lake.files[("lake", "raw/t/other.csv")] = b"c"
    assert storage.list_files(f"{BASE}/raw/t/part-*.parquet") == [
        f"{BASE}/raw/t/part-0.parquet",
        f"{BASE}/raw/t/part-1.parquet",
    ]
    assert storage.read_file(f"{BASE}/raw/t/part-1.parquet") == b"b"
    storage.download_file(f"{BASE}/raw/t/part-0.parquet", str(tmp_path / "x"))
    assert (tmp_path / "x").read_bytes() == b"a"
    storage.replace_directory(f"{BASE}/raw/t", "new.parquet", b"n")
    assert sorted(lake.files) == [("lake", "raw/t/new.parquet")]
    storage.delete_directory(f"{BASE}/raw/t")
    assert not lake.files
    with pytest.raises(ValueError, match="whole container"):
        storage.delete_directory(BASE)


def test_containers_and_folder_markers(lake):
    bucket = "lake@acct.dfs.core.windows.net"
    assert not adls.bucket_exists(bucket)
    assert adls.create_bucket(bucket) == f"abfss://{bucket}"
    assert adls.bucket_exists(bucket)
    marker = f"{BASE}/staging/debussy/credentials/"
    assert not adls.object_exists(marker)
    adls.upload(marker, b"")
    assert adls.object_exists(marker)


def test_copy_to_an_adls_folder_keeps_the_file_name(lake, monkeypatch):
    monkeypatch.setattr(
        storage, "read_file", lambda uri, conn_id=None: f"{uri}|{conn_id}".encode()
    )
    result = storage.copy_file(
        "gs://b/x.csv", f"{BASE}/in/", "adls", "azure_partner", "gcp"
    )
    assert result == f"{BASE}/in/x.csv"
    assert lake.files[("lake", "in/x.csv")] == b"gs://b/x.csv|gcp"
    assert lake.calls[-1] == ("acct", "azure_partner")


def test_spark_gets_hadoop_azure_and_secret_properties(monkeypatch):
    monkeypatch.setattr(spark, "hadoop_version", lambda: "3.5.0")
    variable = "DEBUSSY__AZURE__AZURE_DEBUSSY"
    monkeypatch.setenv(variable, json.dumps({"account_key": "KEY"}))
    config = spark.local_config("azure_debussy", ("acct.dfs.core.windows.net",))
    assert config["packages"] == ["org.apache.hadoop:hadoop-azure:3.5.0"]
    assert config["secret_properties"] == {
        "spark.hadoop.fs.azure.account.key.acct.dfs.core.windows.net": "KEY"
    }
    monkeypatch.setenv(
        variable,
        json.dumps({"tenant_id": "t", "client_id": "c", "client_secret": "s"}),
    )
    secrets = spark.local_config("azure_debussy", ("acct.dfs.core.windows.net",))[
        "secret_properties"
    ]
    host = "acct.dfs.core.windows.net"
    assert secrets[f"spark.hadoop.fs.azure.account.auth.type.{host}"] == "OAuth"
    assert secrets[f"spark.hadoop.fs.azure.account.oauth2.client.endpoint.{host}"] == (
        "https://login.microsoftonline.com/t/oauth2/token"
    )
    monkeypatch.delenv(variable)
    with pytest.raises(ValueError, match="account_key, sas_token or service"):
        spark.local_config("azure_debussy", (host,))


def test_an_azure_platform():
    environment = ConfigEnvironment.load_from_dict(
        {
            "name": "test",
            "platform": AZURE,
            "warehouse": {"type": "actian", "connection_id": "actian_wh"},
            "layers": LAYERS,
        }
    )
    assert environment.raw_vault_bucket == f"{BASE}/raw_vault"
    assert environment.storage_connection_id(environment.raw_vault_bucket) == (
        "azure_debussy"
    )
    assert environment.platform.options == {"account": "acct"}
    with pytest.raises(EnvironmentConfigError, match="bigquery warehouse cannot read"):
        ConfigEnvironment.load_from_dict(
            {
                "name": "test",
                "platform": AZURE,
                "warehouse": "bigquery",
                "layers": LAYERS,
            }
        )
