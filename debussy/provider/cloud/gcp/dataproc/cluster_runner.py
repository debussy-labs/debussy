"""The ``dataproc`` Spark runner: a Dataproc cluster started for the job.

``spark.start`` creates the cluster, ``spark.submit`` runs the PySpark job on
it and ``spark.stop`` deletes it (``debussy.core.contracts.actions.spark``). ``request`` turns
each action into the ``dataproc.*`` action and params that run it, so the
local functions here (``debussy.provider.cloud.gcp.dataproc.client``) and the Airflow
operators (``debussy.orchestrator.airflow.integrations.gcp``) build the same requests.

The runner's ``options`` (from ``engines.spark.options`` and the pipeline's
``spark_config``):

* ``subnet`` (required), ``machine_type`` (required), ``num_workers``
  (secondary workers, required) and ``parallelism`` (required);
* optionally ``master_machine_type_uri``, ``software_config_image_version``,
  ``pip_packages``, ``service_account_scopes``, ``cluster_tags``,
  ``internal_ip_only``, ``endpoint_enable_http_port_access`` and the
  connector versions (``gcs_connector_version``,
  ``bigquery_connector_version``, ``spark_bigquery_connector_version``);
* ``cluster_config``: a whole Dataproc cluster config, used as it is
  instead of the one built from the keys above.

The cluster's name is the job's ``name``, cut to 34 characters; a templated
name is left whole, so the motif keeps it short.
"""

from debussy.provider.cloud.gcp.dataproc import client as dataproc

#: Defaults of the cluster config, overridden by the runner's options.
DEFAULTS = {
    "cluster_tags": ["dataproc"],
    "gcs_connector_version": "2.2.0",
    "bigquery_connector_version": "1.2.0",
    "spark_bigquery_connector_version": "0.19.1",
    "service_account_scopes": ["https://www.googleapis.com/auth/cloud-platform"],
    "master_machine_type_uri": "n1-standard-4",
    "software_config_image_version": "1.4",
    "endpoint_enable_http_port_access": True,
    "internal_ip_only": False,
    "pip_packages": [],
}
WORKER_INSTANCES = 2
WORKER_DISK_CONFIG = {"boot_disk_type": "pd-standard", "boot_disk_size_gb": 1000}
IDLE_DELETE_SECONDS = 8 * 60
#: Longest cluster name.
MAX_NAME_LENGTH = 34


def cluster_name(name: str) -> str:
    """The name cut to Dataproc's limit.

    A templated name is left whole: cutting it would break the template, so the motif
    keeps it short.
    """
    if "{{" in name:
        return name
    return name[:MAX_NAME_LENGTH]


def bucket_name(uri: str | None) -> str | None:
    """The bucket of ``gs://<bucket>/<prefix>``.

    Dataproc takes a bucket name, not a URI.
    """
    if not uri:
        return None
    return uri.removeprefix("gs://").split("/", 1)[0]


def jars_packages(packages) -> str:
    """Maven coordinates as Spark's comma-separated list."""
    if isinstance(packages, str):
        return packages
    return ",".join(packages or ())


def cluster_config(
    project: str,
    region: str,
    zone: str | None,
    staging_bucket: str | None,
    options: dict,
    packages=(),
    properties: dict | None = None,
) -> dict:
    """The Dataproc cluster config of the runner's ``options``."""
    if options.get("cluster_config"):
        return options["cluster_config"]
    from google.protobuf.duration_pb2 import Duration

    settings = {**DEFAULTS, **options}
    timeout = Duration()
    timeout.FromSeconds(500)
    parallelism = str(settings["parallelism"])
    actions_bucket = f"gs://goog-dataproc-initialization-actions-{region}"
    spark_properties = {
        "spark:spark.default.parallelism": parallelism,
        "spark:spark.sql.shuffle.partitions": parallelism,
        "spark:spark.sql.legacy.parquet.int96RebaseModeInWrite": "CORRECTED",
        "spark:spark.jars.packages": jars_packages(
            packages or settings.get("spark_jars_packages")
        ),
        "spark:spark.jars.excludes": "net.sourceforge.f2j:arpack_combined_all",
        "dataproc:dataproc.conscrypt.provider.enable": "false",
        **{f"spark:{key}": value for key, value in (properties or {}).items()},
    }
    return {
        "temp_bucket": bucket_name(staging_bucket),
        "gce_cluster_config": {
            "zone_uri": zone,
            "subnetwork_uri": settings["subnet"],
            "internal_ip_only": settings["internal_ip_only"],
            "tags": settings["cluster_tags"],
            "metadata": {
                "gcs-connector-version": settings["gcs_connector_version"],
                "bigquery-connector-version": settings["bigquery_connector_version"],
                "spark-bigquery-connector-version": settings[
                    "spark_bigquery_connector_version"
                ],
                "PIP_PACKAGES": " ".join(settings["pip_packages"]),
            },
            "service_account_scopes": settings["service_account_scopes"],
        },
        "master_config": {"machine_type_uri": settings["master_machine_type_uri"]},
        "software_config": {
            "image_version": settings["software_config_image_version"],
            "properties": spark_properties,
        },
        "worker_config": {
            "disk_config": WORKER_DISK_CONFIG,
            "machine_type_uri": settings["machine_type"],
            "num_instances": WORKER_INSTANCES,
        },
        "secondary_worker_config": {
            "disk_config": WORKER_DISK_CONFIG,
            "machine_type_uri": settings["machine_type"],
            "num_instances": settings["num_workers"],
        },
        "autoscaling_config": {
            "policy_uri": (
                f"projects/{project}/regions/{region}/autoscalingPolicies/"
                "ephemeral-clusters"
            )
        },
        "initialization_actions": [
            {
                "executable_file": f"{actions_bucket}/python/pip-install.sh",
                "execution_timeout": timeout,
            },
            {
                "executable_file": f"{actions_bucket}/connectors/connectors.sh",
                "execution_timeout": timeout,
            },
        ],
        "endpoint_config": {
            "enable_http_port_access": settings["endpoint_enable_http_port_access"]
        },
        "lifecycle_config": {"idle_delete_ttl": {"seconds": IDLE_DELETE_SECONDS}},
    }


def request(action: str, params: dict) -> tuple[str, dict, frozenset]:
    """The ``dataproc.*`` action, params and templated params of a ``spark.*`` action.

    They run the ``spark.*`` ``action`` with ``params``.
    """
    common = {
        "project_id": params["project"],
        "region": params["region"],
        "gcp_conn_id": params.get("connection_id"),
    }
    name = cluster_name(params["name"])
    if action == "spark.start":
        config = cluster_config(
            params["project"],
            params["region"],
            params.get("zone"),
            params.get("staging_bucket"),
            params.get("options") or {},
            params.get("packages") or (),
            params.get("properties"),
        )
        return (
            "dataproc.create_cluster",
            {**common, "cluster_name": name, "cluster_config": config},
            frozenset({"cluster_name"}),
        )
    if action == "spark.submit":
        pyspark_job = {
            "main_python_file_uri": params["main_file_uri"],
            "args": list(params.get("args") or ()),
        }
        if params.get("py_file_uris"):
            pyspark_job["python_file_uris"] = list(params["py_file_uris"])
        if params.get("jar_file_uris"):
            pyspark_job["jar_file_uris"] = list(params["jar_file_uris"])
        if params.get("properties"):
            pyspark_job["properties"] = dict(params["properties"])
        job = {
            "reference": {"project_id": params["project"]},
            "placement": {"cluster_name": name},
            "pyspark_job": pyspark_job,
        }
        return "dataproc.submit_job", {**common, "job": job}, frozenset({"job"})
    if action == "spark.stop":
        return (
            "dataproc.delete_cluster",
            {**common, "cluster_name": name},
            frozenset({"cluster_name"}),
        )
    raise ValueError(f"The dataproc runner has no action {action!r}")


def _run(action: str, params: dict):
    dataproc_action, request_params, _ = request(action, params)
    function = getattr(dataproc, dataproc_action.partition(".")[2])
    return function(**request_params)


def start(**params) -> str:
    """Create the job's cluster. Returns its name."""
    return _run("spark.start", params)


def submit(**params) -> str:
    """Run the job on the cluster. Returns the Dataproc job id."""
    return _run("spark.submit", params)


def stop(**params) -> str:
    """Delete the job's cluster."""
    return _run("spark.stop", params)
