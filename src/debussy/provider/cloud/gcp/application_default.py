"""Application Default Credentials, for local runs and for Airflow connections."""

import warnings
from typing import Any

SCOPES = ("https://www.googleapis.com/auth/cloud-platform",)


def default_credentials() -> tuple[Any, str | None]:
    """Application Default Credentials, and their project.

    google-auth warns on every call when a ``gcloud`` login has no quota project. The
    warning is silenced: Debussy names the project of each job, and a quota project
    would need a permission (``serviceusage.services.use``) the user may not have.
    """
    import google.auth

    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore", ".*end user credentials from Google Cloud SDK", UserWarning
        )
        return google.auth.default(scopes=SCOPES)
