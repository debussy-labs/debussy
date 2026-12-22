"""Dataproc actions: clusters, jobs and serverless batches.

Each returns plain data (names and ids) for later tasks.
"""

import logging

from debussy.provider.cloud.gcp.credentials import (
    DEFAULT_CONN_ID,
    connection_credentials,
)

log = logging.getLogger(__name__)


def dataproc_client(kind: str, region: str, gcp_conn_id=None):
    """A Dataproc client of ``kind`` on the regional endpoint.

    ``kind`` is ``cluster``, ``job`` or ``batch``.
    """
    from google.cloud import dataproc_v1

    classes = {
        "cluster": dataproc_v1.ClusterControllerClient,
        "job": dataproc_v1.JobControllerClient,
        "batch": dataproc_v1.BatchControllerClient,
    }
    creds, _ = connection_credentials(gcp_conn_id)
    return classes[kind](
        credentials=creds,
        client_options={"api_endpoint": f"{region}-dataproc.googleapis.com:443"},
    )


def create_cluster(
    project_id: str,
    region: str,
    cluster_name: str,
    cluster_config: dict,
    gcp_conn_id: str = DEFAULT_CONN_ID,
    **_,
) -> str:
    """Create a Dataproc cluster and wait until it runs.

    An existing cluster is reused. Returns its name.
    """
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
