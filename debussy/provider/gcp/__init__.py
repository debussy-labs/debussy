"""Google Cloud, with the client libraries (``pip install "debussy[gcp]"``).

* ``credentials``: which credentials and project a connection id uses.
* ``bigquery`` and ``dataproc``: the BigQuery and Dataproc actions, with the
  same params as the Airflow operators the motifs use on Airflow, so a motif
  describes its work once. The local orchestrator registers them as its
  ``bigquery.*`` and ``dataproc.*`` actions.
* ``bigquery_warehouse``: the ``warehouse.*`` actions (``debussy.core.warehouse``) on
  BigQuery, built on ``bigquery``.
"""

#: The warehouses this provider implements (``debussy.provider.warehouses``).
WAREHOUSES = {"bigquery": "debussy.provider.gcp.bigquery_warehouse"}
