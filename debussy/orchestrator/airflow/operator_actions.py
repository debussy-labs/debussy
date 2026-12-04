"""Operator factories for the named actions motifs use.

Each action builds the same operator the motif built before it described its
work as ``TaskSpec`` objects. Operator classes are imported when an action is
built, so the provider packages (for example Google Cloud) are only needed by
pipelines that use them.
"""

from importlib import import_module

from debussy.orchestrator.airflow.tasks import actions

#: Action name -> "module:OperatorClass". The spec's params are passed to the
#: operator as keyword arguments.
OPERATOR_ACTIONS = {
    "bigquery.insert_job": "debussy.orchestrator.airflow.bigquery_job:BigQueryInsertJobOperator",
    "bigquery.create_table": (
        "airflow.providers.google.cloud.operators.bigquery:BigQueryCreateTableOperator"
    ),
    "bigquery.update_table": (
        "airflow.providers.google.cloud.operators.bigquery:BigQueryUpdateTableOperator"
    ),
    "dataproc.create_cluster": (
        "airflow.providers.google.cloud.operators.dataproc"
        ":DataprocCreateClusterOperator"
    ),
    "dataproc.submit_job": (
        "airflow.providers.google.cloud.operators.dataproc:DataprocSubmitJobOperator"
    ),
    "dataproc.delete_cluster": (
        "debussy.orchestrator.airflow.dataproc:DebussyDataprocDeleteClusterOperator"
    ),
    "dataproc.create_batch": (
        "debussy.orchestrator.airflow.dataproc:DataprocServerlessSubmitJobOperator"
    ),
    "debussy.noop": "airflow.providers.standard.operators.empty:EmptyOperator",
    "dbt.run": "debussy.orchestrator.airflow.dbt:DebussyDbtRunOperator",
    "rdbms.to_storage": "debussy.orchestrator.airflow.operators:RdbmsToStorageOperator",
    "storage.to_rdbms": "debussy.orchestrator.airflow.operators:StorageToRdbmsOperator",
}


def _import(path: str):
    module_name, _, attribute = path.partition(":")
    return getattr(import_module(module_name), attribute)


def operator_factory(path: str):
    """A factory that builds the operator at ``path`` ("module:Class") named
    after the spec, with the spec's params as keyword arguments."""

    def build(spec, *, dag, task_group, **operator_kwargs):
        operator_class = _import(path)
        return operator_class(
            task_id=spec.name,
            dag=dag,
            task_group=task_group,
            **spec.params,
            **operator_kwargs,
        )

    build.operator_path = path
    return build


for _name, _path in OPERATOR_ACTIONS.items():
    actions.register(_name, operator_factory(_path))


@actions.register("debussy.begin")
def begin(spec, *, dag, task_group, **operator_kwargs):
    """The first task of a phase (``StartOperator``), which returns the run's
    dates. Its name must be ``begin_<phase>``."""
    from debussy.orchestrator.airflow.motifs import StartOperator

    phase = spec.params["phase"]
    if spec.name != f"begin_{phase}":
        raise ValueError(f"Task {spec.name!r}: a debussy.begin task is begin_{phase}")
    return StartOperator(phase=phase, dag=dag, task_group=task_group, **operator_kwargs)


def _split_gcs_uri(uri: str) -> tuple[str, str]:
    """The bucket and object name of ``gs://<bucket>/<name>``. Split before
    rendering, so a template may be in the name but not in the bucket."""
    if not uri.startswith("gs://"):
        raise ValueError(f"Expected a gs:// URI, got {uri!r}")
    bucket, _, name = uri[len("gs://") :].partition("/")
    if not bucket or not name:
        raise ValueError(f"{uri!r} must name a bucket and an object")
    return bucket, name


@actions.register("storage.to_storage")
def storage_to_storage(spec, *, dag, task_group, **operator_kwargs):
    """Copy the exported file with the providers' transfer operators:
    ``GCSToGCSOperator`` (``gcs``), ``GCSToS3Operator`` (``s3``, Amazon
    provider), ``GCSToAzureBlobStorageOperator`` (``azure_blob``, Microsoft
    Azure provider), ``GCSToSFTPOperator`` (``sftp``, needs the SFTP provider)
    or ``GCSToLocalFilesystemOperator`` (``local``). A destination without a
    transfer operator (``adls``) gets ``StorageToStorageOperator``, built on
    the providers' hooks. See ``StorageToStorageMotif`` for the params."""
    params = spec.params
    destination_type = params["destination_type"]
    bucket, name = _split_gcs_uri(params["source_uri"])
    common = {"task_id": spec.name, "dag": dag, "task_group": task_group}
    common.update(operator_kwargs)
    if destination_type == "gcs":
        from airflow.providers.google.cloud.transfers.gcs_to_gcs import (
            GCSToGCSOperator,
        )

        destination_bucket, destination_object = _split_gcs_uri(
            params["destination_uri"]
        )
        return GCSToGCSOperator(
            source_bucket=bucket,
            source_object=name,
            destination_bucket=destination_bucket,
            destination_object=destination_object,
            exact_match=True,
            gcp_conn_id=params["destination_connection_id"],
            **common,
        )
    gcp_conn_id = params.get("gcp_conn_id") or "google_cloud_default"
    if destination_type == "sftp":
        from airflow.providers.google.cloud.transfers.gcs_to_sftp import (
            GCSToSFTPOperator,
        )

        return GCSToSFTPOperator(
            source_bucket=bucket,
            source_object=name,
            destination_path=params["destination_uri"],
            keep_directory_structure=False,
            gcp_conn_id=gcp_conn_id,
            sftp_conn_id=params["destination_connection_id"],
            **common,
        )
    if destination_type == "local":
        from airflow.providers.google.cloud.transfers.gcs_to_local import (
            GCSToLocalFilesystemOperator,
        )

        return GCSToLocalFilesystemOperator(
            bucket=bucket,
            object_name=name,
            filename=params["destination_uri"],
            gcp_conn_id=gcp_conn_id,
            **common,
        )
    if destination_type == "s3":
        from airflow.providers.amazon.aws.transfers.gcs_to_s3 import GCSToS3Operator

        folder = params["destination_uri"]
        if not folder.startswith("s3://"):
            raise ValueError(f"An s3 destination is an s3:// folder, got {folder!r}")
        return GCSToS3Operator(
            gcs_bucket=bucket,
            prefix=name,
            gcp_conn_id=gcp_conn_id,
            dest_aws_conn_id=params["destination_connection_id"],
            dest_s3_key=folder.rstrip("/") + "/",
            replace=True,
            flatten_structure=True,
            **common,
        )
    if destination_type == "azure_blob":
        from airflow.providers.microsoft.azure.transfers.gcs_to_wasb import (
            GCSToAzureBlobStorageOperator,
        )

        from debussy.orchestrator.airflow.operators import _container_and_path

        container, folder = _container_and_path(params["destination_uri"])
        return GCSToAzureBlobStorageOperator(
            gcs_bucket=bucket,
            prefix=name,
            gcp_conn_id=gcp_conn_id,
            container_name=container,
            blob_prefix=folder.rstrip("/") + "/",
            wasb_conn_id=params["destination_connection_id"],
            replace=True,
            flatten_structure=True,
            **common,
        )
    if destination_type == "adls":
        from debussy.orchestrator.airflow.operators import StorageToStorageOperator

        return StorageToStorageOperator(
            source_uri=params["source_uri"],
            destination_uri=params["destination_uri"],
            source_type="gcs",
            destination_type="adls",
            source_conn_id=gcp_conn_id,
            destination_conn_id=params["destination_connection_id"],
            keep_file_name=True,
            **common,
        )
    raise ValueError(f"Unsupported destination_type {destination_type!r}")
