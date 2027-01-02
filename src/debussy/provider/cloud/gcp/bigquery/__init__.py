"""BigQuery, with the client libraries.

* ``client``: the ``bigquery.*`` actions (``insert_job``, ``create_table``,
  ``update_table``), which take BigQuery's REST configuration. They are
  re-exported here.
* ``jobs``: builders of BigQuery REST job and table references
  (``BigQueryJobMixin``, ``TableReference``, ``BigQueryTimePartitioning``).
* ``warehouse``: the ``warehouse.*`` actions (``debussy.core.contracts.actions.warehouse``) on
  BigQuery, built on ``client``.
"""

from debussy.provider.cloud.gcp.bigquery.client import (
    bigquery_client,
    create_table,
    insert_job,
    update_table,
    write_rows,
)

__all__ = [
    "bigquery_client",
    "create_table",
    "insert_job",
    "update_table",
    "write_rows",
]
