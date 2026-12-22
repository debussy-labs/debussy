"""The ``dataproc_serverless`` Spark runner: a Dataproc Serverless batch.

``spark.submit`` runs the PySpark job as a batch and waits for it
(``debussy.core.contracts.actions.spark``); there is no runtime to start or stop. ``request``
turns it into the ``dataproc.create_batch`` action and params, for the local
function (``debussy.provider.cloud.gcp.dataproc.client``) and the Airflow operator alike.

The runner's ``options``: ``subnet`` (required), and optionally
``runtime_version`` and ``service_account``. The batch id is the job's
``name``.
"""

from debussy.provider.cloud.gcp.dataproc import client as dataproc


def batch(params: dict) -> dict:
    """The Dataproc batch of the ``spark.submit`` ``params``."""
    options = params.get("options") or {}
    pyspark_batch = {
        "main_python_file_uri": params["main_file_uri"],
        "args": list(params.get("args") or ()),
    }
    if params.get("py_file_uris"):
        pyspark_batch["python_file_uris"] = list(params["py_file_uris"])
    jar_file_uris = params.get("jar_file_uris") or options.get("spark_jars_packages")
    if jar_file_uris:
        pyspark_batch["jar_file_uris"] = list(jar_file_uris)
    execution = {"subnetwork_uri": options["subnet"]}
    if options.get("service_account"):
        execution["service_account"] = options["service_account"]
    result = {
        "pyspark_batch": pyspark_batch,
        "environment_config": {"execution_config": execution},
    }
    properties = dict(params.get("properties") or {})
    if params.get("packages"):
        properties["spark.jars.packages"] = ",".join(params["packages"])
    runtime = {}
    if properties:
        runtime["properties"] = properties
    if options.get("runtime_version"):
        runtime["version"] = options["runtime_version"]
    if runtime:
        result["runtime_config"] = runtime
    return result


def request(action: str, params: dict) -> tuple[str, dict, frozenset]:
    """The ``dataproc.create_batch`` action of ``spark.submit``.

    It comes with its params and templated params.
    """
    if action != "spark.submit":
        raise ValueError(f"The dataproc_serverless runner has no action {action!r}")
    return (
        "dataproc.create_batch",
        {
            "project_id": params["project"],
            "region": params["region"],
            "batch": batch(params),
            "batch_id": params["name"],
            "gcp_conn_id": params.get("connection_id"),
        },
        frozenset({"batch", "batch_id"}),
    )


def submit(**params) -> str:
    """Run the job as a batch. Returns the batch's name."""
    _, request_params, _ = request("spark.submit", params)
    return dataproc.create_batch(**request_params)
