"""Which credentials and project a Google Cloud connection id uses.

``gcp_conn_id`` names an Airflow connection on Airflow. Outside Airflow it
selects:

* ``DEBUSSY__GCP__<CONN_ID>`` (the connection id in upper case), a JSON
  object with any of ``project``, ``key_path`` (a service account key file)
  and ``location``. For example
  ``DEBUSSY__GCP__GOOGLE_CLOUD_DEBUSSY='{"project": "my-project"}'``.
* Otherwise Application Default Credentials: ``GOOGLE_APPLICATION_CREDENTIALS``
  or ``gcloud auth application-default login``, with the project from
  ``GOOGLE_CLOUD_PROJECT`` or the credentials.
"""

import json
import os
from dataclasses import dataclass
from typing import Any

SCOPES = ("https://www.googleapis.com/auth/cloud-platform",)
DEFAULT_CONN_ID = "google_cloud_default"


@dataclass(frozen=True)
class GcpSettings:
    """Where the local orchestrator finds the credentials of one connection id."""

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
