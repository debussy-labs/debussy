"""BigQuery targets of a dbt profiles file on a local run.

On Airflow, ``DebussyDbtRunOperator`` puts the key of the Google Cloud
connection into ``service-account-json`` targets. Locally a connection id is
a ``DEBUSSY__GCP__<CONN_ID>`` variable or Application Default Credentials
(``debussy.provider.cloud.gcp.credentials``), so the same target is run:

* with ``method: service-account`` and ``keyfile: <key_path>`` when the
  connection has a key file (the key is not copied);
* with ``method: oauth`` (Application Default Credentials) otherwise.

A target with no ``project`` (or ``database``) gets the connection's project.
"""

import os

from debussy.provider.cloud.gcp.credentials import gcp_settings


def local_target(target: dict, connection_id: str | None) -> dict | None:
    """``target`` for a local run, or ``None`` when it needs nothing."""
    settings = gcp_settings(connection_id)
    filled = dict(target)
    if str(filled.get("method", "")).lower() == "service-account-json":
        filled.pop("keyfile_json", None)
        if settings.key_path:
            filled["method"] = "service-account"
            filled["keyfile"] = os.path.abspath(os.path.expanduser(settings.key_path))
        else:
            filled["method"] = "oauth"
    if not (filled.get("project") or filled.get("database")) and settings.project:
        filled["project"] = settings.project
    return None if filled == target else filled
