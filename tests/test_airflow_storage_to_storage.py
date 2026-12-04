"""storage.to_storage on Airflow: the Google provider's transfer operators."""

import datetime as dt

import pytest

from tests.resource.workflow_for_testing import WorkflowServiceForTesting

pytest.importorskip("airflow.providers.google")

from airflow.sdk import DAG  # noqa: E402

from debussy.orchestrator.airflow.tasks import build_task  # noqa: E402
from debussy.pipeline.reverse_etl.motif.storage_to_storage_motif import (  # noqa: E402
    StorageToStorageMotif,
)

SOURCE = "gs://exports/retl/data_{{ logical_date }}.parquet"


def operator(destination_type, destination_uri, connection="dest"):
    motif = StorageToStorageMotif(
        workflow_service=WorkflowServiceForTesting(),
        config=None,
        name="copy",
        destination_type=destination_type,
        destination_uri=destination_uri,
        destination_connection_id=connection,
        gcp_conn_id="lakehouse",
    )
    motif.setup(storage_uri_prefix=SOURCE)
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
    assert (task.gcp_conn_id, task.sftp_conn_id) == ("lakehouse", "partner_sftp")


def test_local_destinations_use_gcs_to_local():
    task = operator("local", "/data/retl.parquet", connection=None)
    assert type(task).__name__ == "GCSToLocalFilesystemOperator"
    assert (task.bucket, task.object_name) == (
        "exports",
        "retl/data_{{ logical_date }}.parquet",
    )
    assert task.filename == "/data/retl.parquet"
    assert task.gcp_conn_id == "lakehouse"


def test_a_gcs_destination_must_be_a_gcs_object():
    with pytest.raises(ValueError, match="gs:// URI"):
        operator("gcs", "/tmp/file.parquet")
    with pytest.raises(ValueError, match="bucket and an object"):
        operator("gcs", "gs://only-a-bucket")


def test_building_the_operators_needs_no_connection(monkeypatch):
    # Parsing a DAG must not look connections up.
    monkeypatch.delenv("AIRFLOW_CONN_DEST", raising=False)
    operator("gcs", "gs://partner/in/data.parquet")
