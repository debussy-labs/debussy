"""Google Cloud on Airflow: operators, action table, storage hooks and credentials.

``debussy.provider.cloud.gcp`` has what Debussy does on Google Cloud, with the client
libraries, whatever runs it. This module is what only Airflow has:

* ``OPERATOR_ACTIONS`` maps each GCP action a motif emits (``bigquery.*``,
  ``dataproc.*``) to the operator that runs it, as ``"module:Class"``: the Google
  provider's operators, or the subclasses defined below when Debussy needs a small
  change (``template_ext`` for ``BigQueryInsertJobOperator``, a missing cluster that is
  not an error for ``DebussyDataprocDeleteClusterOperator``...). The spec's params are
  the operator's keyword arguments.
* ``FACTORIES`` maps actions that need more than one operator class to a function that
  builds the right one: ``storage.to_storage`` picks the providers' transfer operator
  for the destination (``GCSToGCSOperator``, ``GCSToS3Operator``...).
* ``AIRFLOW_WAREHOUSES`` maps the BigQuery warehouse to the factory that builds the
  operator of a ``warehouse.*`` action on it
  (``debussy.provider.cloud.gcp.bigquery.warehouse``).
* ``STORAGES`` holds the Cloud Storage hooks of Debussy's own operators
  (``debussy.orchestrator.airflow.storages``).
* ``CONNECTIONS`` gives the provider's functions the credentials of an Airflow
  connection, when they run inside a task (``debussy.connections.orchestrated``).

``debussy.orchestrator.airflow.tasks.actions`` registers these tables next to the
cloud-neutral ones. The subclasses are defined only when the Google provider is
installed (``HAS_GOOGLE_PROVIDER``), so this module imports without it.

Fallback without the Google provider
------------------------------------

The provider operators are the default: they bring deferrable mode, job links in the
Airflow UI, cancelling the job when the task is killed, and OpenLineage. When the
operator of an action cannot be imported (``debussy[airflow]`` without ``airflow-gcp``),
or ``DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS=false``, Debussy builds a
``DebussyActionOperator`` instead (``debussy.orchestrator.airflow.tasks.fallback``): it
runs the action's local function inside the task, with the credentials of the task's
Airflow connection. That needs the client libraries (``debussy[gcp]``).
"""

import json
import os
from collections.abc import Sequence
from typing import Any

from debussy.provider.cloud.gcp.application_default import SCOPES, default_credentials

#: The package with the Google provider's operators and hooks.
PROVIDER_PACKAGE = "apache-airflow-providers-google"

#: Airflow provider package -> the Debussy extra that installs it.
AIRFLOW_EXTRAS = {PROVIDER_PACKAGE: "airflow-gcp"}

try:
    from airflow.providers.google.cloud.operators.bigquery import (
        BigQueryInsertJobOperator as _BigQueryInsertJobOperator,
    )
    from airflow.providers.google.cloud.operators.dataproc import (
        DataprocCreateBatchOperator,
        DataprocDeleteClusterOperator,
    )
except ImportError:
    HAS_GOOGLE_PROVIDER = False
else:
    HAS_GOOGLE_PROVIDER = True

    class BigQueryInsertJobOperator(_BigQueryInsertJobOperator):
        """The provider's operator, reading ``.json`` and ``.sql`` files.

        The files are named in its templated fields.
        """

        template_ext = (".json", ".sql")

    class DebussyDataprocDeleteClusterOperator(DataprocDeleteClusterOperator):
        """The provider's operator; a cluster that is already gone is not an error."""

        def execute(self, context: dict):
            from google.api_core.exceptions import NotFound

            try:
                super().execute(context)
            except NotFound:
                self.log.info("Cluster not found. It may already have been deleted.")

    class DataprocServerlessSubmitJobOperator(DataprocCreateBatchOperator):
        """The provider's batch operator, with ``batch`` and ``batch_id`` templated."""

        template_fields: Sequence[str] = (
            "project_id",
            "batch",
            "batch_id",
            "region",
            "impersonation_chain",
        )

        def __init__(
            self,
            region: str | None = None,
            project_id: str | None = None,
            batch: dict[str, Any] = None,
            batch_id: str | None = None,
            timeout: float | None = None,
            gcp_conn_id: str = "google_cloud_default",
            **kwargs,
        ):
            super().__init__(
                region=region,
                project_id=project_id,
                batch=batch,
                batch_id=batch_id,
                timeout=timeout,
                gcp_conn_id=gcp_conn_id,
                **kwargs,
            )

        def execute(self, context):
            DataprocCreateBatchOperator.execute(self, context)


_PROVIDER = "airflow.providers.google.cloud.operators"
_THIS = __name__

#: Action -> "module:OperatorClass" of the operator that runs it on Airflow.
OPERATOR_ACTIONS = {
    "bigquery.insert_job": f"{_THIS}:BigQueryInsertJobOperator",
    "bigquery.create_table": f"{_PROVIDER}.bigquery:BigQueryCreateTableOperator",
    "bigquery.update_table": f"{_PROVIDER}.bigquery:BigQueryUpdateTableOperator",
    "dataproc.create_cluster": f"{_PROVIDER}.dataproc:DataprocCreateClusterOperator",
    "dataproc.submit_job": f"{_PROVIDER}.dataproc:DataprocSubmitJobOperator",
    "dataproc.delete_cluster": f"{_THIS}:DebussyDataprocDeleteClusterOperator",
    "dataproc.create_batch": f"{_THIS}:DataprocServerlessSubmitJobOperator",
}


def __getattr__(name):
    # The subclasses above, asked for without the Google provider.
    if name in (
        "BigQueryInsertJobOperator",
        "DebussyDataprocDeleteClusterOperator",
        "DataprocServerlessSubmitJobOperator",
    ):
        raise ImportError(
            f"{name} needs the Google provider: pip install {PROVIDER_PACKAGE}"
            ' (or "debussy[airflow-gcp]")',
            name=_PROVIDER,
        )
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


# ---------------------------------------------------------------------------
# storage.to_storage: the providers' transfer operators from Cloud Storage
# ---------------------------------------------------------------------------
def split_gcs_uri(uri: str) -> tuple[str, str]:
    """The bucket and object name of ``gs://<bucket>/<name>``.

    It is split before rendering, so a template may be in the name but not in the
    bucket.
    """
    if not uri.startswith("gs://"):
        raise ValueError(f"Expected a gs:// URI, got {uri!r}")
    bucket, _, name = uri[len("gs://") :].partition("/")
    if not bucket or not name:
        raise ValueError(f"{uri!r} must name a bucket and an object")
    return bucket, name


def storage_to_storage(spec, *, dag, task_group, **operator_kwargs):
    """Copy the exported file with the providers' transfer operators.

    They are ``GCSToGCSOperator`` (``gcs``), ``GCSToS3Operator`` (``s3``, Amazon
    provider), ``GCSToAzureBlobStorageOperator`` (``azure_blob``, Microsoft Azure
    provider), ``GCSToSFTPOperator`` (``sftp``, needs the SFTP provider) or
    ``GCSToLocalFilesystemOperator`` (``local``). A destination without a transfer
    operator (``adls``) gets ``StorageToStorageOperator``, built on the providers'
    hooks, and one that no Airflow integration declares runs its provider's own copy in
    the task. See ``StorageToStorageMotif`` for the params.
    """
    params = spec.params
    destination_type = params["destination_type"]
    common = {"task_id": spec.name, "dag": dag, "task_group": task_group}
    common.update(operator_kwargs)
    if not params["source_uri"].startswith("gs://"):
        # The platform is not Google Cloud (s3://, abfss://...): no transfer
        # operator starts there, so the providers' hooks copy the file.
        return _copy_without_transfer(spec, common)
    bucket, name = split_gcs_uri(params["source_uri"])
    if destination_type == "gcs":
        from airflow.providers.google.cloud.transfers.gcs_to_gcs import (
            GCSToGCSOperator,
        )

        destination_bucket, destination_object = split_gcs_uri(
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
    gcp_conn_id = params.get("storage_conn_id") or "google_cloud_default"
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

        from debussy.orchestrator.airflow.integrations.azure import container_and_path

        container, folder = container_and_path(params["destination_uri"])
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
    return _copy_without_transfer(spec, common)


def _copy_without_transfer(spec, common: dict):
    """The copy to a destination that has no transfer operator.

    It is ``StorageToStorageOperator``: the file is downloaded with the source's hook
    and uploaded with the destination's. Every destination but ``gcs`` and ``local`` is
    a folder where the file keeps its name. A destination that a provider copies to, but
    no Airflow integration declares, runs that copy in the task.
    """
    from debussy.orchestrator.airflow.operators.storage import (
        StorageToStorageOperator,
    )
    from debussy.orchestrator.airflow.storages import storage_type, storages
    from debussy.orchestrator.airflow.tasks.fallback import DebussyActionOperator
    from debussy.routing.storage import local_destination_types

    params = spec.params
    destination_type = params["destination_type"]
    if (
        destination_type not in storages()
        and destination_type in local_destination_types()
    ):
        return DebussyActionOperator(
            action=spec.action,
            action_params=dict(params),
            templated=frozenset(spec.templated),
            **common,
        )
    return StorageToStorageOperator(
        source_uri=params["source_uri"],
        destination_uri=params["destination_uri"],
        source_type=storage_type(params["source_uri"]),
        destination_type=destination_type,
        source_conn_id=params.get("storage_conn_id"),
        destination_conn_id=params["destination_connection_id"],
        keep_file_name=destination_type not in ("gcs", "local"),
        **common,
    )


# ---------------------------------------------------------------------------
# warehouse.*: the BigQuery operators
# ---------------------------------------------------------------------------
# The params of the BigQuery actions that may hold templates.
_TEMPLATED = frozenset(
    {"configuration", "project_id", "dataset_id", "table_id", "table_resource"}
)


def _protect_descriptions(operator) -> None:
    """Keep catalog text literal inside the operator's templated dictionaries.

    Airflow renders a whole resource recursively, including nested record fields
    and the schema of a load. Only wrap text it could change or read as a file.
    """
    from airflow.sdk import literal

    extensions = tuple(operator.template_ext)
    dag = operator.get_dag()
    custom = dag and (dag.render_template_as_native_obj or dag.jinja_environment_kwargs)

    def protect(value):
        if isinstance(value, list):
            return [protect(item) for item in value]
        if not isinstance(value, dict):
            return value
        result = {key: protect(item) for key, item in value.items()}
        text = result.get("description")
        if isinstance(text, str) and (
            custom
            or "{" in text
            or text.endswith(extensions)
            or "\n" in text
            or "\r" in text
        ):
            result["description"] = literal(text)
        return result

    for field in ("table_resource", "configuration"):
        if field in operator.template_fields:
            setattr(operator, field, protect(getattr(operator, field)))


def bigquery_warehouse(spec, *, dag, task_group, **operator_kwargs):
    """A ``warehouse.*`` action on BigQuery.

    See ``debussy.core.contracts.actions.warehouse``. It is the operator of the BigQuery
    action that runs it
    (``debussy.provider.cloud.gcp.bigquery.warehouse.bigquery_request``).
    """
    import dataclasses

    from debussy.orchestrator.airflow.tasks.actions import operator_factory
    from debussy.provider.cloud.gcp.bigquery.warehouse import bigquery_request

    action, params = bigquery_request(spec.action, dict(spec.params))
    templated = frozenset(params) & _TEMPLATED if spec.templated else frozenset()
    bigquery_spec = dataclasses.replace(
        spec, action=action, params=params, templated=templated
    )
    build = operator_factory(OPERATOR_ACTIONS[action])
    operator = build(bigquery_spec, dag=dag, task_group=task_group, **operator_kwargs)
    if spec.params.get("columns") or spec.params.get("description"):
        _protect_descriptions(operator)
    return operator


#: Action -> operator factory, for actions that pick their operator class.
FACTORIES = {"storage.to_storage": storage_to_storage}

#: Warehouse -> the factory that builds the operator of a ``warehouse.*``
#: action on it (``debussy.routing.warehouse``).
AIRFLOW_WAREHOUSES = {"bigquery": bigquery_warehouse}


def spark_runner(runner_module: str):
    """The factory of a ``spark.*`` action on a Dataproc runner.

    See ``debussy.core.contracts.actions.spark``. It is the operator of the
    ``dataproc.*`` action its ``request`` turns it into.
    """

    def build(spec, *, dag, task_group, **operator_kwargs):
        import dataclasses
        from importlib import import_module

        from debussy.orchestrator.airflow.tasks.actions import operator_factory

        params = dict(spec.params)
        params.pop("runner", None)
        action, request_params, templated = import_module(runner_module).request(
            spec.action, params
        )
        dataproc_spec = dataclasses.replace(
            spec,
            action=action,
            params=request_params,
            templated=templated if spec.templated else frozenset(),
        )
        return operator_factory(OPERATOR_ACTIONS[action])(
            dataproc_spec, dag=dag, task_group=task_group, **operator_kwargs
        )

    return build


_DATAPROC_RUNNER = spark_runner("debussy.provider.cloud.gcp.dataproc.cluster_runner")

#: Spark runner -> ``spark.*`` action -> the factory of its operator
#: (``debussy.routing.spark``).
AIRFLOW_SPARK_RUNNERS = {
    "dataproc": {
        "spark.start": _DATAPROC_RUNNER,
        "spark.submit": _DATAPROC_RUNNER,
        "spark.stop": _DATAPROC_RUNNER,
    },
    "dataproc_serverless": {
        "spark.submit": spark_runner(
            "debussy.provider.cloud.gcp.dataproc.serverless_runner"
        ),
    },
}


# ---------------------------------------------------------------------------
# Cloud Storage for Debussy's own operators
# ---------------------------------------------------------------------------
def _gcs_hook(conn_id):
    from airflow.providers.google.cloud.hooks.gcs import GCSHook

    return GCSHook(gcp_conn_id=conn_id or "google_cloud_default")


def gcs_download(uri: str, local_path: str, conn_id: str | None) -> None:
    """Download ``gs://<bucket>/<name>`` to ``local_path``."""
    bucket, name = split_gcs_uri(uri)
    _gcs_hook(conn_id).download(bucket, name, filename=local_path)


def gcs_upload(local_path: str, uri: str, conn_id: str | None) -> None:
    """Upload ``local_path`` to ``gs://<bucket>/<name>``."""
    bucket, name = split_gcs_uri(uri)
    _gcs_hook(conn_id).upload(bucket, name, filename=local_path)


def gcs_list(pattern: str, conn_id: str | None) -> list[str]:
    """The URIs of the objects matching ``gs://<bucket>/<glob>``, sorted."""
    bucket, glob = split_gcs_uri(pattern)
    names = _gcs_hook(conn_id).list(bucket, match_glob=glob)
    return sorted(f"gs://{bucket}/{name}" for name in names)


def gcs_read(uri: str, conn_id: str | None) -> bytes:
    """The bytes of ``gs://<bucket>/<name>``."""
    bucket, name = split_gcs_uri(uri)
    return _gcs_hook(conn_id).download(bucket, name)


def gcs_replace_directory(
    uri: str, file_name: str, data: bytes, conn_id: str | None
) -> str:
    """Delete the objects under ``gs://<bucket>/<prefix>/`` and write ``data``.

    The data is written as ``<prefix>/<file_name>``. Returns the new object's URI.
    """
    bucket, _, prefix = uri[len("gs://") :].strip("/").partition("/")
    hook = _gcs_hook(conn_id)
    for name in hook.list(bucket, prefix=f"{prefix}/" if prefix else None):
        hook.delete(bucket, name)
    name = f"{prefix}/{file_name}" if prefix else file_name
    hook.upload(bucket, name, data=data, mime_type="application/octet-stream")
    return f"gs://{bucket}/{name}"


def gcs_delete_directory(uri: str, conn_id: str | None) -> None:
    """Delete the objects under ``gs://<bucket>/<prefix>/``."""
    bucket, _, prefix = uri[len("gs://") :].strip("/").partition("/")
    if not prefix:
        raise ValueError(f"{uri} names a whole bucket: refusing to empty it")
    hook = _gcs_hook(conn_id)
    for name in hook.list(bucket, prefix=f"{prefix}/"):
        hook.delete(bucket, name)


#: Storage type -> its operations with the provider's hook (see
#: ``debussy.orchestrator.airflow.storages``).
STORAGES = {
    "gcs": {
        "schemes": ("gs",),
        "download": gcs_download,
        "upload": gcs_upload,
        "read": gcs_read,
        "list": gcs_list,
        "replace_directory": gcs_replace_directory,
        "delete_directory": gcs_delete_directory,
        "provider": PROVIDER_PACKAGE,
    },
}


def connection_credentials(gcp_conn_id: str) -> tuple[Any, str | None]:
    """The credentials and project of the Airflow connection ``gcp_conn_id``.

    They come from the Google provider's ``GoogleBaseHook``, else (no provider) from the
    connection's ``key_path``, ``keyfile_dict`` and ``project`` extras, or Application
    Default Credentials.
    """
    try:
        from airflow.providers.google.common.hooks.base_google import (
            GoogleBaseHook,
        )
    except ImportError:
        return _connection_credentials_without_provider(gcp_conn_id)
    hook = GoogleBaseHook(gcp_conn_id=gcp_conn_id)
    return hook.get_credentials_and_project_id()


def _extra(extras: dict, key: str):
    # Older connections prefix the keys with the connection type.
    return extras.get(key) or extras.get(f"extra__google_cloud_platform__{key}")


def _connection_credentials_without_provider(gcp_conn_id: str):
    from airflow.sdk import BaseHook

    extras = BaseHook.get_connection(gcp_conn_id).extra_dejson
    project = _extra(extras, "project")
    keyfile = _extra(extras, "keyfile_dict")
    key_path = _extra(extras, "key_path")
    if keyfile or key_path:
        from google.oauth2 import service_account

        if keyfile:
            info = json.loads(keyfile) if isinstance(keyfile, str) else keyfile
            creds = service_account.Credentials.from_service_account_info(
                info, scopes=SCOPES
            )
        else:
            creds = service_account.Credentials.from_service_account_file(
                os.path.expanduser(key_path), scopes=SCOPES
            )
        return creds, project or creds.project_id
    creds, default_project = default_credentials()
    return creds, project or default_project


#: Connection kind -> the function that reads it
#: (``debussy.orchestrator.airflow.connections``).
CONNECTIONS = {"gcp": connection_credentials}
