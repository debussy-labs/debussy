from collections.abc import Sequence
from typing import Any

from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateBatchOperator,
    DataprocDeleteClusterOperator,
)


class DebussyDataprocDeleteClusterOperator(DataprocDeleteClusterOperator):
    def execute(self, context: dict):
        from google.api_core.exceptions import NotFound

        try:
            super().execute(context)
        except NotFound:
            self.log.info("Cluster not found. It may already have been deleted.")


class DataprocServerlessSubmitJobOperator(DataprocCreateBatchOperator):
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
