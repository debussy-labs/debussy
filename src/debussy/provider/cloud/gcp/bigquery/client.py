"""BigQuery actions: jobs and tables.

Each returns plain data (ids) for later tasks.
"""

import logging

from debussy.provider.cloud.gcp.credentials import (
    DEFAULT_CONN_ID,
    connection_credentials,
    gcp_settings,
)

log = logging.getLogger(__name__)


def bigquery_client(gcp_conn_id=None, project=None, location=None):
    from google.cloud import bigquery

    settings = gcp_settings(gcp_conn_id)
    creds, default_project = connection_credentials(gcp_conn_id)
    return bigquery.Client(
        project=project or default_project,
        credentials=creds,
        location=location or settings.location,
    )


def without_none(value):
    """``value`` without the ``None`` entries of its dicts."""
    if isinstance(value, dict):
        return {k: without_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [without_none(item) for item in value]
    return value


def run_job(
    configuration: dict,
    gcp_conn_id: str = DEFAULT_CONN_ID,
    project_id: str | None = None,
    location: str | None = None,
    **_,
):
    """Run a BigQuery job (query, load, extract or copy), and wait for it.

    Returns the job and its result. ``configuration`` is the REST job configuration.
    """
    client = bigquery_client(gcp_conn_id, project_id, location)
    job = client.create_job(without_none(configuration))
    log.info("BigQuery job %s started", job.job_id)
    result = job.result()
    log.info("BigQuery job %s done", job.job_id)
    return job, result


def insert_job(**params) -> str:
    """Run a BigQuery job, as ``run_job`` does. Returns the job id."""
    job, _ = run_job(**params)
    return job.job_id


def write_rows(**params) -> str:
    """Run a job that loads files or runs a query. Returns the number of rows written.

    A query that writes to no table gives the rows that it changed, or ``0``.
    """
    configuration = without_none(params["configuration"])
    job, result = run_job(**params)
    if "load" in configuration:
        rows = job.output_rows
    elif "destinationTable" in configuration["query"]:
        rows = result.total_rows
    else:
        rows = job.num_dml_affected_rows
    log.info("BigQuery job %s wrote rows=%s", job.job_id, rows or 0)
    return str(rows or 0)


def _table(project_id, dataset_id, table_id, table_resource):
    from google.cloud import bigquery

    resource = without_none(dict(table_resource or {}))
    resource["tableReference"] = {
        "projectId": project_id,
        "datasetId": dataset_id,
        "tableId": table_id,
    }
    return bigquery.Table.from_api_repr(resource), resource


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
    """Create a table.

    An existing table is kept (``if_exists`` ``log``, ``ignore`` or ``skip``) or is an
    error (``fail``). Returns its id.
    """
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
    """Update the fields of a table that ``table_resource`` sets (or ``fields``).

    Returns its id.
    """
    client = bigquery_client(gcp_conn_id, project_id, location)
    table, resource = _table(
        project_id or client.project, dataset_id, table_id, table_resource
    )
    fields = fields or [key for key in resource if key != "tableReference"]
    client.update_table(table, fields)
    return f"{table.project}.{dataset_id}.{table_id}"
