"""The ``local`` Spark runner: ``spark-submit`` on this machine.

``spark.submit`` runs the job file with ``spark-submit --master local[*]``
and waits for it (``debussy.core.contracts.actions.spark``). It needs PySpark, which brings
``spark-submit`` (``pip install "debussy[spark]"``), and Java. With a storage
root (``--local``, ``--storage-root``), ``gs://``... URIs are read under it
(``debussy.provider.cloud.nocloud``). Without one, the job reads and writes the
buckets themselves: the provider of each scheme it names declares what Spark
needs for it in ``SPARK_STORAGE`` (for ``gs://``, the Cloud Storage
connector, ``debussy.provider.cloud.gcp.dataproc.connector``; for ``s3://``,
Hadoop's S3A, ``debussy.provider.cloud.aws.spark``; for ``abfss://``, Hadoop's
ABFS, ``debussy.provider.cloud.azure.spark``), with the credentials of the
params' ``connection_id``. The job files are the installed package's.

The runner's ``options``: ``master`` (default ``local[*]``) and
``spark_submit`` (the command, default the one of the PySpark installed
with Debussy).
"""

import json
import logging
import os
import re
import subprocess
import sys
from importlib import import_module
from pathlib import Path

from debussy.provider.cloud.nocloud import local_uri, storage_root
from debussy.registry.providers import declared

log = logging.getLogger(__name__)

#: The variable that passes secret Spark properties (storage credentials) to
#: the job files (``debussy.engine.spark``), which read it.
SECRET_PROPERTIES_VARIABLE = "DEBUSSY__SPARK__SECRET_PROPERTIES"  # noqa: S105 (a name)


def spark_submit() -> list[str]:
    """The ``spark-submit`` command of the installed PySpark."""
    try:
        import pyspark
    except ModuleNotFoundError as error:
        raise ModuleNotFoundError(
            'The local Spark runner needs PySpark: pip install "debussy[spark]"',
            name="pyspark",
        ) from error
    home = Path(pyspark.__file__).resolve().parent
    return [str(home / "bin" / "spark-submit")]


def command(params: dict) -> list[str]:
    """The ``spark-submit`` command line of the ``spark.submit`` ``params``."""
    options = params.get("options") or {}
    base = options.get("spark_submit")
    line = list(base.split() if isinstance(base, str) else base or spark_submit())
    line += ["--master", options.get("master", "local[*]")]
    line += ["--name", params["name"]]
    if params.get("packages"):
        line += ["--packages", ",".join(params["packages"])]
    if params.get("jar_file_uris"):
        line += ["--jars", ",".join(local_uri(uri) for uri in params["jar_file_uris"])]
    if params.get("py_file_uris"):
        py_files = ",".join(local_uri(uri) for uri in params["py_file_uris"])
        line += ["--py-files", py_files]
    for key, value in (params.get("properties") or {}).items():
        line += ["--conf", f"{key}={value}"]
    line.append(local_uri(params["main_file_uri"]))
    line += [_local_arg(arg) for arg in params.get("args") or ()]
    return line


#: A storage URI (``gs://...``); ``jdbc:mysql://...`` is not one.
_STORAGE_URI = re.compile(r"^[a-z][a-z0-9+.-]*://")


def _local_arg(arg) -> str:
    """An argument with a storage URI mapped under the storage root."""
    arg = str(arg)
    return local_uri(arg) if _STORAGE_URI.match(arg) else arg


def _uris(params: dict) -> list[str]:
    values = [params["main_file_uri"], *(params.get("py_file_uris") or ())]
    values += [str(arg) for arg in params.get("args") or ()]
    return [value for value in values if _STORAGE_URI.match(value)]


def _hosts(params: dict, scheme: str) -> set[str]:
    """The hosts of the job's ``scheme://`` URIs (after ``@`` when there is one).

    For example ``<account>.dfs.core.windows.net`` for ``abfss://``.
    """
    return {
        uri.partition("://")[2].split("/", 1)[0].rpartition("@")[2]
        for uri in _uris(params)
        if uri.startswith(f"{scheme}://")
    }


def with_storage(params: dict) -> dict:
    """``params`` with what Spark needs for the storage schemes the job names.

    It applies when no storage root stands in for them: the providers' ``SPARK_STORAGE``
    JARs, packages and properties (``spark_config.properties`` win), and the variables
    of the ``spark-submit`` process (``environment``, such as credentials, kept off its
    command line).
    """
    if storage_root() is not None:
        return params
    providers = declared("SPARK_STORAGE")
    schemes = sorted({uri.partition("://")[0] for uri in _uris(params)})
    jars, packages, properties, environment, secrets = [], [], {}, {}, {}
    for scheme in schemes:
        if scheme not in providers:
            continue
        config = import_module(providers[scheme]).local_config(
            params.get("connection_id"), hosts=tuple(sorted(_hosts(params, scheme)))
        )
        jars += config.get("jar_file_uris", [])
        packages += config.get("packages", [])
        properties.update(config.get("properties", {}))
        environment.update(config.get("environment", {}))
        secrets.update(config.get("secret_properties", {}))
    if not (jars or packages or properties or environment or secrets):
        return params
    found = {
        **params,
        "jar_file_uris": [*jars, *(params.get("jar_file_uris") or ())],
        "properties": {**properties, **(params.get("properties") or {})},
        "environment": environment,
        "secret_properties": secrets,
    }
    if packages:
        found["packages"] = [*packages, *(params.get("packages") or ())]
    return found


def error_text(stderr: str, lines: int = 20) -> str:
    """The part of spark-submit's ``stderr`` that explains a failure.

    It is the last Python traceback, else the last ``lines`` lines that are not Spark's
    own INFO logs.
    """
    text = stderr.strip()
    if "Traceback (most recent call last)" in text:
        return text[text.rindex("Traceback (most recent call last)") :]
    kept = [line for line in text.splitlines() if " INFO " not in line]
    return "\n".join(kept[-lines:])


def submit(**params) -> str:
    """Run the job with ``spark-submit`` and wait for it. Returns its name."""
    params = with_storage(params)
    return _run(params, command(params))


def _run(params: dict, line: list[str]) -> str:
    environment = {
        **os.environ,
        **(params.get("environment") or {}),
        # Secret properties go to the job in its environment, which only this
        # user can read: never on the command line (``ps`` shows it to every
        # user) or on disk. The job files set them on their Spark session.
        **(
            {SECRET_PROPERTIES_VARIABLE: json.dumps(params["secret_properties"])}
            if params.get("secret_properties")
            else {}
        ),
        # JDBC reads and writes a time without a zone in the zone of the JVM, and the
        # engines take it as UTC: another zone would shift it.
        "TZ": "UTC",
        "PYSPARK_PYTHON": os.environ.get("PYSPARK_PYTHON", sys.executable),
        "PATH": f"{Path(sys.executable).parent}{os.pathsep}{os.environ.get('PATH', '')}",
    }
    log.info("spark-submit %s", params["main_file_uri"])
    # ``line`` is spark-submit and the job's own arguments, without a shell.
    result = subprocess.run(  # noqa: S603
        line, env=environment, capture_output=True, text=True
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"spark-submit failed with exit code {result.returncode}:\n"
            f"{error_text(result.stderr + chr(10) + result.stdout)}"
        )
    return params["name"]
