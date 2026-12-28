"""storage.to_storage on Airflow: the Google provider's transfer operators."""

import datetime as dt

import pytest

from tests.resource.workflow_for_testing import WorkflowServiceForTesting

pytest.importorskip("airflow.providers.google")

from airflow.sdk import DAG

from debussy.orchestrator.airflow.tasks.build import build_task
from debussy.pipeline.reverse_etl.motif.storage_to_storage import (
    StorageToStorageMotif,
)

SOURCE = "gs://exports/retl/data_{{ logical_date }}.parquet"


def operator(destination_type, destination_uri, connection="dest", source=SOURCE):
    motif = StorageToStorageMotif(
        workflow_service=WorkflowServiceForTesting(),
        config=None,
        name="copy",
        destination_type=destination_type,
        destination_uri=destination_uri,
        destination_connection_id=connection,
        gcp_conn_id="warehouse",
    )
    motif.setup(storage_uri_prefix=source)
    (spec,) = motif.tasks()
    dag = DAG(dag_id="copy", schedule=None, start_date=dt.datetime(2026, 1, 1))
    return build_task(spec, dag=dag)


def test_gcs_destinations_use_gcs_to_gcs():
    task = operator("gcs", "gs://partner/in/data_{{ ds }}.parquet")
    assert type(task).__name__ == "GCSToGCSOperator"
    assert (task.source_bucket, task.source_object) == (
        "exports",
        "retl/data_{{ logical_date }}.parquet",
    )
    assert (task.destination_bucket, task.destination_object) == (
        "partner",
        "in/data_{{ ds }}.parquet",
    )
    assert task.exact_match is True
    assert task.gcp_conn_id == "dest"


def test_sftp_destinations_use_gcs_to_sftp():
    pytest.importorskip("airflow.providers.sftp")
    task = operator("sftp", "/upload/retl", connection="partner_sftp")
    assert type(task).__name__ == "GCSToSFTPOperator"
    assert (task.source_bucket, task.source_object) == (
        "exports",
        "retl/data_{{ logical_date }}.parquet",
    )
    assert task.destination_path == "/upload/retl"
    assert task.keep_directory_structure is False
    assert (task.gcp_conn_id, task.sftp_conn_id) == ("warehouse", "partner_sftp")


def test_local_destinations_use_gcs_to_local():
    task = operator("local", "/data/retl.parquet", connection=None)
    assert type(task).__name__ == "GCSToLocalFilesystemOperator"
    assert (task.bucket, task.object_name) == (
        "exports",
        "retl/data_{{ logical_date }}.parquet",
    )
    assert task.filename == "/data/retl.parquet"
    assert task.gcp_conn_id == "warehouse"


def test_a_gcs_destination_must_be_a_gcs_object():
    with pytest.raises(ValueError, match="gs:// URI"):
        operator("gcs", "/tmp/file.parquet")
    with pytest.raises(ValueError, match="bucket and an object"):
        operator("gcs", "gs://only-a-bucket")


def test_building_the_operators_needs_no_connection(monkeypatch):
    # Parsing a DAG must not look connections up.
    monkeypatch.delenv("AIRFLOW_CONN_DEST", raising=False)
    operator("gcs", "gs://partner/in/data.parquet")


def test_s3_destinations_use_gcs_to_s3():
    pytest.importorskip("airflow.providers.amazon")
    task = operator("s3", "s3://partner/in", connection="aws_partner")
    assert type(task).__name__ == "GCSToS3Operator"
    assert (task.gcs_bucket, task.prefix) == (
        "exports",
        "retl/data_{{ logical_date }}.parquet",
    )
    assert task.dest_s3_key == "s3://partner/in/"
    assert task.flatten_structure is True
    assert task.replace is True
    assert (task.gcp_conn_id, task.dest_aws_conn_id) == ("warehouse", "aws_partner")


def test_azure_blob_destinations_use_gcs_to_azure_blob():
    pytest.importorskip("airflow.providers.microsoft.azure")
    task = operator(
        "azure_blob",
        "wasbs://landing@partner.blob.core.windows.net/in/retl",
        connection="azure_partner",
    )
    assert type(task).__name__ == "GCSToAzureBlobStorageOperator"
    assert (task.gcs_bucket, task.prefix) == (
        "exports",
        "retl/data_{{ logical_date }}.parquet",
    )
    assert (task.container_name, task.blob_prefix) == ("landing", "in/retl/")
    assert task.flatten_structure is True
    assert (task.gcp_conn_id, task.wasb_conn_id) == ("warehouse", "azure_partner")


def test_adls_destinations_use_the_generic_operator_on_provider_hooks():
    from debussy.orchestrator.airflow.operators.storage import StorageToStorageOperator

    task = operator(
        "adls", "abfss://lake@partner.dfs.core.windows.net/in", connection="adls_p"
    )
    assert isinstance(task, StorageToStorageOperator)
    assert task.source_uri == SOURCE
    assert (task.source_type, task.destination_type) == ("gcs", "adls")
    assert (task.source_conn_id, task.destination_conn_id) == ("warehouse", "adls_p")
    assert task.keep_file_name is True


def generic(**kwargs):
    from debussy.orchestrator.airflow.operators.storage import StorageToStorageOperator

    return StorageToStorageOperator(task_id="copy", **kwargs)


def test_the_generic_operator_downloads_then_uploads(monkeypatch):
    from debussy.orchestrator.airflow.integrations import azure, gcp

    calls = []

    def download(uri, local_path, conn_id):
        calls.append(("download", uri, conn_id))
        with open(local_path, "wb") as file:
            file.write(b"data")

    def upload(local_path, uri, conn_id):
        with open(local_path, "rb") as file:
            calls.append(("upload", uri, conn_id, file.read()))

    monkeypatch.setitem(gcp.STORAGES["gcs"], "download", download)
    monkeypatch.setitem(azure.STORAGES["adls"], "upload", upload)
    task = generic(
        source_uri="gs://exports/retl/data.parquet",
        destination_uri="abfss://lake@partner.dfs.core.windows.net/in/",
        destination_type="adls",
        source_conn_id="gcp",
        destination_conn_id="adls",
        keep_file_name=True,
    )
    destination = "abfss://lake@partner.dfs.core.windows.net/in/data.parquet"
    assert task.execute({}) == destination
    assert calls == [
        ("download", "gs://exports/retl/data.parquet", "gcp"),
        ("upload", destination, "adls", b"data"),
    ]


def test_the_generic_operator_copies_local_files(tmp_path):
    source = tmp_path / "data.csv"
    source.write_bytes(b"id\n1\n")
    target = tmp_path / "out/nested/copy.csv"
    task = generic(
        source_uri=str(source),
        destination_uri=str(target),
        source_type="local",
        destination_type="local",
    )
    assert task.execute({}) == str(target)
    assert target.read_bytes() == b"id\n1\n"


def test_the_generic_operator_refuses_unknown_storages():
    with pytest.raises(ValueError, match="Unsupported storage type 'ftp'"):
        generic(source_uri="a", destination_uri="b", destination_type="ftp")


def test_azure_uris_name_a_container_and_a_path():
    from debussy.orchestrator.airflow.integrations.azure import container_and_path

    assert container_and_path("abfss://lake@acct.dfs.core.windows.net/a/b.csv") == (
        "lake",
        "a/b.csv",
    )
    assert container_and_path("wasbs://box/a.csv") == ("box", "a.csv")
    with pytest.raises(ValueError, match="wasbs:// or abfss://"):
        container_and_path("s3://bucket/key")
    with pytest.raises(ValueError, match="container and a path"):
        container_and_path("wasbs://box")


def test_the_generic_operator_uses_the_provider_hooks(monkeypatch, tmp_path):
    pytest.importorskip("airflow.providers.amazon")
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    loads = []
    monkeypatch.setattr(S3Hook, "__init__", lambda self, aws_conn_id: None)
    monkeypatch.setattr(
        S3Hook, "load_file", lambda self, **kwargs: loads.append(kwargs)
    )
    source = tmp_path / "data.csv"
    source.write_bytes(b"x")
    generic(
        source_uri=str(source),
        destination_uri="s3://partner/in/",
        source_type="local",
        destination_type="s3",
        keep_file_name=True,
    ).execute({})
    (load,) = loads
    assert (load["bucket_name"], load["key"], load["replace"]) == (
        "partner",
        "in/data.csv",
        True,
    )


def test_a_source_outside_cloud_storage_uses_the_generic_operator():
    """On an aws or azure platform the exported file is not in Cloud
    Storage: the providers' hooks copy it, and folders keep its name."""
    pytest.importorskip("airflow.providers.amazon")
    source = "s3://exports/retl/data.parquet"
    task = operator("s3", "s3://partner/in", connection="aws_p", source=source)
    assert type(task).__name__ == "StorageToStorageOperator"
    assert (task.source_type, task.destination_type) == ("s3", "s3")
    assert (task.source_conn_id, task.destination_conn_id) == ("warehouse", "aws_p")
    assert task.keep_file_name is True
    task = operator("gcs", "gs://partner/in/data.parquet", source=source)
    assert (task.destination_type, task.keep_file_name) == ("gcs", False)


@pytest.fixture
def bucket(monkeypatch):
    """The objects of a fake Cloud Storage bucket, ``exports``: name -> bytes."""
    from fnmatch import fnmatch

    from airflow.providers.google.cloud.hooks.gcs import GCSHook

    objects = {}

    def download(self, bucket_name, object_name, filename=None):
        assert (bucket_name, self.gcp_conn_id) == ("exports", "warehouse")
        if filename is None:
            return objects[object_name]
        with open(filename, "wb") as file:
            file.write(objects[object_name])
        return filename

    def upload(self, bucket_name, object_name, filename=None, data=None, **kwargs):
        assert (bucket_name, self.gcp_conn_id) == ("exports", "warehouse")
        if filename is not None:
            with open(filename, "rb") as file:
                data = file.read()
        objects[object_name] = data

    def list_(self, bucket_name, prefix=None, match_glob=None):
        return [
            name
            for name in objects
            if name.startswith(prefix or "") and fnmatch(name, match_glob or "*")
        ]

    monkeypatch.setenv("AIRFLOW_CONN_WAREHOUSE", "google-cloud-platform://")
    monkeypatch.setattr(GCSHook, "download", download)
    monkeypatch.setattr(GCSHook, "upload", upload)
    monkeypatch.setattr(GCSHook, "list", list_)
    monkeypatch.setattr(GCSHook, "delete", lambda self, _, name: objects.pop(name))
    return objects


def test_the_cloud_storage_hook_copies_reads_and_lists(bucket, tmp_path):
    from debussy.orchestrator.airflow import storages

    source = tmp_path / "data.csv"
    source.write_bytes(b"id\n1\n")
    generic(
        source_uri=str(source),
        destination_uri="gs://exports/in/part-1.csv",
        source_type="local",
        destination_type="gcs",
        destination_conn_id="warehouse",
    ).execute({})
    bucket["in/part-0.csv"] = b"id\n0\n"
    bucket["in/other.csv"] = b""
    assert storages.list_files("gs://exports/in/part-*.csv", "warehouse") == [
        "gs://exports/in/part-0.csv",
        "gs://exports/in/part-1.csv",
    ]
    assert storages.read("gs://exports/in/part-1.csv", "warehouse") == b"id\n1\n"
    copy = tmp_path / "copy.csv"
    storages.download("gs://exports/in/part-0.csv", str(copy), "warehouse")
    assert copy.read_bytes() == b"id\n0\n"


def test_the_cloud_storage_hook_replaces_only_its_directory(bucket):
    from debussy.orchestrator.airflow import storages

    bucket.update({"raw/films/old.parquet": b"old", "raw/films_2/keep.parquet": b"k"})
    uri = storages.replace_directory(
        "gs://exports/raw/films/", "new.parquet", b"new", "warehouse"
    )
    assert uri == "gs://exports/raw/films/new.parquet"
    assert bucket == {"raw/films/new.parquet": b"new", "raw/films_2/keep.parquet": b"k"}
    storages.delete_directory("gs://exports/raw/films", "warehouse")
    assert bucket == {"raw/films_2/keep.parquet": b"k"}
    with pytest.raises(ValueError, match="refusing to empty it"):
        storages.delete_directory("gs://exports", "warehouse")
