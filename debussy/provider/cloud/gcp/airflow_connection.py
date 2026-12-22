"""The credentials of a Google Cloud connection of Airflow.

Apart from ``airflow``, whose operators use the BigQuery client, so ``credentials`` can
use it without a cycle.
"""

import json
import os
from typing import Any

from debussy.provider.cloud.gcp.application_default import (
    SCOPES,
    default_credentials,
)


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
