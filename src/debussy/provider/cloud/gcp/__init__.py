"""Google Cloud, with the client libraries (``pip install "debussy[gcp]"``).

* ``credentials``: which credentials and project a connection id uses.
* ``bigquery`` (a package: ``client``, ``jobs``, ``warehouse``) and
  ``dataproc``: the BigQuery and Dataproc actions, with the same params as the
  Airflow operators the motifs use on Airflow, so a motif describes its work
  once. The local orchestrator registers them as its ``bigquery.*`` and
  ``dataproc.*`` actions. ``bigquery.warehouse`` implements the
  ``warehouse.*`` actions (``debussy.core.contracts.actions.warehouse``) on BigQuery.
"""

#: The warehouses this provider implements (``debussy.routing.warehouse``).
WAREHOUSES = {"bigquery": "debussy.provider.cloud.gcp.bigquery.warehouse"}

#: Type system of table definitions -> the map of its names to ISO SQL types
#: (``debussy.core.contracts.types``).
TYPE_SYSTEMS = {"bigquery": "debussy.provider.cloud.gcp.bigquery.types:ISO_TYPES"}
#: The type system of a definition that names none, until Debussy 3.0: 1.x only
#: ran on BigQuery.
DEFAULT_TYPE_SYSTEM = {"name": "bigquery"}
#: Column types ISO SQL does not have. A warehouse without them keeps their text or
#: refuses them.
EXTENSION_TYPES = {"GEOGRAPHY": "a shape on the Earth's surface"}

#: Warehouse -> the storage schemes it loads from: BigQuery reads Cloud
#: Storage only, so it needs a ``gcp`` platform (``ConfigEnvironment``).
WAREHOUSE_LOAD_SCHEMES = {"bigquery": ("gs",)}

#: The SQL of a new pipeline's queries (``debussy new pipeline``).
WAREHOUSE_SQL = {
    "bigquery": {
        "timestamp": "TIMESTAMP('{value}')",
        "now": "CURRENT_TIMESTAMP()",
        "quote": "`",
        # The pipeline fills it with the table's full name.
        "reverse_etl_table": "`{reverse_etl_table_uri}`",
    }
}

#: dbt adapter type -> the function that fills its targets of a profiles file
#: on local runs (``debussy.engine.dbt.profiles``).
DBT_PROFILES = {
    "bigquery": "debussy.provider.cloud.gcp.bigquery.dbt_profile:local_target"
}

#: Storage URI scheme -> the module with ``bucket_exists`` and
#: ``create_bucket`` (``debussy.routing.resources``).
BUCKETS = {"gs": "debussy.provider.cloud.gcp.storage"}

#: Storage URI scheme -> the module that reads and writes its files
#: (``debussy.routing.storage``).
FILE_SYSTEMS = {"gs": "debussy.provider.cloud.gcp.storage"}

#: ``storage.to_storage`` destination type -> the function that copies a file
#: there on local runs (``debussy.routing.storage.copy_file``).
STORAGE_DESTINATIONS = {"gcs": "debussy.provider.cloud.gcp.storage:copy_to"}

#: Secret URI prefix -> the function that reads such a secret
#: (``debussy.connections.secrets``).
SECRET_STORES = {"projects/": "debussy.provider.cloud.gcp.secret_manager:read"}

#: Provider type -> the scheme of its storage URIs; a bucket written without
#: one gets it (``ConfigEnvironment.storage_uri``).
STORAGE_SCHEMES = {"gcp": "gs"}

#: Provider type -> its part of a new environment file (``debussy init``)
#: (``debussy.core.config.environment.scaffold``).
SCAFFOLD = {"gcp": "debussy.provider.cloud.gcp.scaffold"}

#: The provider and warehouse of the flat environment layout of earlier
#: versions, which only ran on Google Cloud
#: (``debussy.core.config.environment.migration.flat_to_layered``).
FLAT_LAYOUT = {"provider": "gcp", "warehouse": "bigquery"}

#: The Spark runners of this provider (``debussy.routing.spark``): Dataproc
#: clusters started for the job (``runtime``) and Dataproc Serverless batches,
#: on a ``gcp`` platform (``platform``), with its project and region.
SPARK_RUNNERS = {
    "dataproc": {
        "module": "debussy.provider.cloud.gcp.dataproc.cluster_runner",
        "runtime": True,
        "platform": "gcp",
    },
    "dataproc_serverless": {
        "module": "debussy.provider.cloud.gcp.dataproc.serverless_runner",
        "runtime": False,
        "platform": "gcp",
    },
}

#: Platform type -> the Spark runner used when the environment names none.
SPARK_DEFAULT_RUNNERS = {"gcp": "dataproc"}

#: URI scheme -> the module whose ``local_config(connection_id)`` gives a
#: Spark job outside the cloud what it needs to read and write that scheme
#: (the Cloud Storage connector, ``debussy.provider.cloud.gcp.dataproc.connector``).
SPARK_STORAGE = {"gs": "debussy.provider.cloud.gcp.dataproc.connector"}

#: The actions the local orchestrator runs with this provider.
LOCAL_ACTIONS = {
    "bigquery.insert_job": "debussy.provider.cloud.gcp.bigquery:insert_job",
    "bigquery.create_table": "debussy.provider.cloud.gcp.bigquery:create_table",
    "bigquery.update_table": "debussy.provider.cloud.gcp.bigquery:update_table",
    "dataproc.create_cluster": "debussy.provider.cloud.gcp.dataproc.client:create_cluster",
    "dataproc.submit_job": "debussy.provider.cloud.gcp.dataproc.client:submit_job",
    "dataproc.delete_cluster": "debussy.provider.cloud.gcp.dataproc.client:delete_cluster",
    "dataproc.create_batch": "debussy.provider.cloud.gcp.dataproc.client:create_batch",
}

#: Top-level module -> the extra that installs it, for the message when it is
#: missing (``debussy.registry.providers.missing_extra``).
EXTRAS = {"google": "gcp"}
