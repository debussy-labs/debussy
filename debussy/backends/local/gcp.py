"""Google Cloud actions for the local backend, with the client libraries.

They take the same params as the Airflow operators the motifs use on Airflow,
so a motif describes its work once. ``gcp_conn_id`` names an Airflow
connection there; locally it selects the credentials:

* ``DEBUSSY__GCP__<CONN_ID>`` (the connection id in upper case), a JSON
  object with any of ``project``, ``key_path`` (a service account key file)
  and ``location``. For example
  ``DEBUSSY__GCP__GOOGLE_CLOUD_DEBUSSY='{"project": "my-project"}'``.
* Otherwise Application Default Credentials: ``GOOGLE_APPLICATION_CREDENTIALS``
  or ``gcloud auth application-default login``, with the project from
  ``GOOGLE_CLOUD_PROJECT`` or the credentials.

Each action returns plain data (ids and names) for later tasks.
"""

import json
import logging
import os
from dataclasses import dataclass
from typing import Any

from debussy.backends.local.actions import actions

log = logging.getLogger(__name__)

SCOPES = ("https://www.googleapis.com/auth/cloud-platform",)
DEFAULT_CONN_ID = "google_cloud_default"


# ---------------------------------------------------------------------------
# Credentials and clients
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class GcpSettings:
    """Where the local backend finds the credentials of one connection id."""

    project: str | None = None
    key_path: str | None = None
    location: str | None = None


def gcp_settings(gcp_conn_id: str | None) -> GcpSettings:
    """The settings of ``gcp_conn_id`` from ``DEBUSSY__GCP__<CONN_ID>``."""
    conn_id = gcp_conn_id or DEFAULT_CONN_ID
    variable = "DEBUSSY__GCP__" + conn_id.upper().replace("-", "_").replace(".", "_")
    raw = os.environ.get(variable)
    if not raw:
        return GcpSettings(project=os.environ.get("GOOGLE_CLOUD_PROJECT"))
    try:
        data = json.loads(raw)
    except ValueError:
        raise ValueError(f"{variable} must be a JSON object") from None
    unknown = set(data) - {"project", "key_path", "location"}
    if not isinstance(data, dict) or unknown:
        raise ValueError(
            f"{variable} accepts project, key_path and location; got {sorted(data)}"
        )
    return GcpSettings(
        project=data.get("project") or os.environ.get("GOOGLE_CLOUD_PROJECT"),
        key_path=data.get("key_path"),
        location=data.get("location"),
    )


def credentials(settings: GcpSettings) -> tuple[Any, str | None]:
    """The credentials and project of ``settings``."""
    if settings.key_path:
        from google.oauth2 import service_account

        creds = service_account.Credentials.from_service_account_file(
            os.path.expanduser(settings.key_path), scopes=SCOPES
        )
        return creds, settings.project or creds.project_id
    import google.auth

    creds, project = google.auth.default(scopes=SCOPES)
    return creds, settings.project or project


def bigquery_client(gcp_conn_id=None, project=None, location=None):
    from google.cloud import bigquery

    settings = gcp_settings(gcp_conn_id)
    creds, default_project = credentials(settings)
    return bigquery.Client(
        project=project or default_project,
        credentials=creds,
        location=location or settings.location,
    )


def dataproc_client(kind: str, region: str, gcp_conn_id=None):
    """A Dataproc client of ``kind`` (``cluster``, ``job`` or ``batch``) on
    the regional endpoint."""
    from google.cloud import dataproc_v1

    classes = {
        "cluster": dataproc_v1.ClusterControllerClient,
        "job": dataproc_v1.JobControllerClient,
        "batch": dataproc_v1.BatchControllerClient,
    }
    creds, _ = credentials(gcp_settings(gcp_conn_id))
    return classes[kind](
        credentials=creds,
        client_options={"api_endpoint": f"{region}-dataproc.googleapis.com:443"},
    )


def _without_none(value):
    """``value`` without the ``None`` entries of its dicts."""
    if isinstance(value, dict):
        return {k: _without_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_without_none(item) for item in value]
    return value


# ---------------------------------------------------------------------------
# BigQuery
# ---------------------------------------------------------------------------
@actions.register("bigquery.insert_job")
def insert_job(
    configuration: dict,
    gcp_conn_id: str = DEFAULT_CONN_ID,
    project_id: str | None = None,
    location: str | None = None,
    **_,
) -> str:
    """Run a BigQuery job (query, load, extract or copy) and wait for it.
    Returns the job id. ``configuration`` is the REST job configuration."""
    client = bigquery_client(gcp_conn_id, project_id, location)
    job = client.create_job(_without_none(configuration))
    log.info("BigQuery job %s started", job.job_id)
    job.result()
    log.info("BigQuery job %s done", job.job_id)
    return job.job_id


def _table(project_id, dataset_id, table_id, table_resource):
    from google.cloud import bigquery

    resource = _without_none(dict(table_resource or {}))
    resource["tableReference"] = {
        "projectId": project_id,
        "datasetId": dataset_id,
        "tableId": table_id,
    }
    return bigquery.Table.from_api_repr(resource), resource


@actions.register("bigquery.create_table")
def create_table(
    dataset_id: str,
    table_id: str,
    project_id: str | None = None,
    table_resource: dict | None = None,
    gcp_conn_id: str = DEFAULT_CONN_ID,
    if_exists: str = "log",
    location: str | None = None,
    **_,
) -> str:
    """Create a table. An existing table is kept (``if_exists`` ``log``,
    ``ignore`` or ``skip``) or is an error (``fail``). Returns its id."""
    from google.api_core.exceptions import Conflict

    client = bigquery_client(gcp_conn_id, project_id, location)
    table, _ = _table(
        project_id or client.project, dataset_id, table_id, table_resource
    )
    try:
        client.create_table(table)
        log.info("Created table %s", table.full_table_id or table.table_id)
    except Conflict:
        if if_exists == "fail":
            raise
        log.info("Table %s.%s already exists", dataset_id, table_id)
    return f"{table.project}.{dataset_id}.{table_id}"


@actions.register("bigquery.update_table")
def update_table(
    dataset_id: str,
    table_id: str,
    table_resource: dict,
    project_id: str | None = None,
    fields: list | None = None,
    gcp_conn_id: str = DEFAULT_CONN_ID,
    location: str | None = None,
    **_,
) -> str:
    """Update the fields of a table that ``table_resource`` sets (or
    ``fields``). Returns its id."""
    client = bigquery_client(gcp_conn_id, project_id, location)
    table, resource = _table(
        project_id or client.project, dataset_id, table_id, table_resource
    )
    fields = fields or [key for key in resource if key != "tableReference"]
    client.update_table(table, fields)
    return f"{table.project}.{dataset_id}.{table_id}"


# ---------------------------------------------------------------------------
# Dataproc
# ---------------------------------------------------------------------------
@actions.register("dataproc.create_cluster")
def create_cluster(
    project_id: str,
    region: str,
    cluster_name: str,
    cluster_config: dict,
    gcp_conn_id: str = DEFAULT_CONN_ID,
    **_,
) -> str:
    """Create a Dataproc cluster and wait until it runs. An existing cluster
    is reused. Returns its name."""
    from google.api_core.exceptions import AlreadyExists

    client = dataproc_client("cluster", region, gcp_conn_id)
    cluster = {
        "project_id": project_id,
        "cluster_name": cluster_name,
        "config": cluster_config,
    }
    try:
        client.create_cluster(
            request={"project_id": project_id, "region": region, "cluster": cluster}
        ).result()
        log.info("Created Dataproc cluster %s", cluster_name)
    except AlreadyExists:
        log.info("Dataproc cluster %s already exists", cluster_name)
    return cluster_name


@actions.register("dataproc.submit_job")
def submit_job(
    job: dict, region: str, project_id: str, gcp_conn_id: str = DEFAULT_CONN_ID, **_
) -> str:
    """Submit a Dataproc job and wait for it to finish. Returns the job id."""
    client = dataproc_client("job", region, gcp_conn_id)
    operation = client.submit_job_as_operation(
        request={"project_id": project_id, "region": region, "job": job}
    )
    finished = operation.result()
    job_id = finished.reference.job_id
    log.info("Dataproc job %s done", job_id)
    return job_id


@actions.register("dataproc.delete_cluster")
def delete_cluster(
    project_id: str,
    region: str,
    cluster_name: str,
    gcp_conn_id: str = DEFAULT_CONN_ID,
    **_,
) -> str:
    """Delete a Dataproc cluster. A missing cluster is not an error."""
    from google.api_core.exceptions import NotFound

    client = dataproc_client("cluster", region, gcp_conn_id)
    try:
        client.delete_cluster(
            request={
                "project_id": project_id,
                "region": region,
                "cluster_name": cluster_name,
            }
        ).result()
        log.info("Deleted Dataproc cluster %s", cluster_name)
    except NotFound:
        log.info("Dataproc cluster %s not found; already deleted", cluster_name)
    return cluster_name


@actions.register("dataproc.create_batch")
def create_batch(
    project_id: str,
    region: str,
    batch: dict,
    batch_id: str | None = None,
    gcp_conn_id: str = DEFAULT_CONN_ID,
    **_,
) -> str:
    """Run a Dataproc Serverless batch and wait for it. Returns its name."""
    client = dataproc_client("batch", region, gcp_conn_id)
    request = {"parent": f"projects/{project_id}/locations/{region}", "batch": batch}
    if batch_id:
        request["batch_id"] = batch_id
    finished = client.create_batch(request=request).result()
    log.info("Dataproc batch %s done", finished.name)
    return finished.name
