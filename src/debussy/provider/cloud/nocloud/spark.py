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

On Windows, the job file runs with Python, and PySpark starts ``spark-submit`` itself:
``spark-submit.cmd`` cuts an argument with several lines, such as a query. Hadoop needs
``winutils.exe`` there to use local files. Without a ``HADOOP_HOME``, which says where
it is, the job gets a file system for Hadoop that does not need it.
"""

import json
import logging
import os
import re
import shlex
import subprocess
import sys
from importlib import import_module
from pathlib import Path

from debussy.connections.jars import cached_jar
from debussy.core.local import WINDOWS, local_home, system_path
from debussy.provider.cloud.nocloud import local_uri, storage_root
from debussy.registry.providers import declared

log = logging.getLogger(__name__)

#: The variable that passes secret Spark properties (storage credentials) to
#: the job files (``debussy.engine.spark``), which read it.
SECRET_PROPERTIES_VARIABLE = "DEBUSSY__SPARK__SECRET_PROPERTIES"  # noqa: S105 (a name)

#: A file system for Hadoop that reads and writes local files without ``winutils.exe``,
#: and the SHA-256 of its JAR.
WINDOWS_FILES_URL = (
    "https://repo1.maven.org/maven2/com/globalmentor/hadoop-bare-naked-local-fs/"
    "0.1.0/hadoop-bare-naked-local-fs-0.1.0.jar"
)
WINDOWS_FILES_SHA256 = (
    "e0cc30fb0531eb0b59468dc0abf5b257533d2365b5e9f45e795edd707aa78c62"
)
WINDOWS_FILES_CLASS = "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem"
CLASS_PATH = "spark.driver.extraClassPath"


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
    base = (params.get("options") or {}).get("spark_submit")
    line = list(base.split() if isinstance(base, str) else base or spark_submit())
    return [*line, *_options(params), *_job(params)]


def _options(params: dict) -> list[str]:
    """The options of ``spark-submit``."""
    options = params.get("options") or {}
    line = ["--master", options.get("master", "local[*]")]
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
    return line


def _job(params: dict) -> list[str]:
    """The job file and its arguments."""
    arguments = [_local_arg(arg) for arg in params.get("args") or ()]
    return [local_uri(params["main_file_uri"]), *arguments]


#: A storage URI (``gs://...``); ``jdbc:mysql://...`` is not one.
_STORAGE_URI = re.compile(r"^[a-z][a-z0-9+.-]*://")
#: The start of a local path: a query can start with a comment (``/*``).
_LOCAL_PATH = re.compile(r"^([A-Za-z]:[\\/]|file://|\.|/(?!\*))")


def _local_arg(arg) -> str:
    """An argument with a storage URI mapped under the storage root.

    On Windows a local path also gets the names that the storage writes there.
    """
    arg = str(arg)
    arg = local_uri(arg) if _STORAGE_URI.match(arg) else arg
    if WINDOWS and _LOCAL_PATH.match(arg):
        # Hadoop reads a backslash in a pattern as an escape.
        return system_path(arg).replace("\\", "/")
    return arg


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
    own INFO logs. When Java did not start, the lines before the traceback say why.
    """
    text = stderr.strip()
    if "[JAVA_GATEWAY_EXITED]" in text:
        text = text.partition("Traceback (most recent call last)")[0].strip() or text
    elif "Traceback (most recent call last)" in text:
        return text[text.rindex("Traceback (most recent call last)") :]
    kept = [line for line in text.splitlines() if " INFO " not in line]
    return "\n".join(kept[-lines:])


def submit(**params) -> str:
    """Run the job with ``spark-submit`` and wait for it. Returns its name."""
    params = with_storage(params)
    if WINDOWS and not (params.get("options") or {}).get("spark_submit"):
        spark_submit()  # says what to install when there is no PySpark
        params = _on_windows(params)
        return _run(params, [sys.executable, *_job(params)])
    return _run(params, command(params))


def _hadoop_home() -> str:
    """A ``HADOOP_HOME`` whose ``winutils.exe`` is an empty file.

    Spark sets the permissions of each JAR it gets. Hadoop fails when the program for it
    does not exist, and goes on when it does not run: Windows needs no such permissions.
    """
    home = (local_home() / "cache" / "hadoop").resolve()
    program = home / "bin" / "winutils.exe"
    program.parent.mkdir(parents=True, exist_ok=True)
    program.touch()
    return str(home)


def _on_windows(params: dict) -> dict:
    """``params`` with what the job needs to start ``spark-submit`` by itself."""
    environment = dict(params.get("environment") or {})
    if not os.environ.get("HADOOP_HOME"):
        environment["HADOOP_HOME"] = _hadoop_home()
        properties = params.get("properties") or {}
        # On the class path, and not in the packages: spark-submit reads local files
        # before it loads the packages.
        jar = cached_jar(
            WINDOWS_FILES_URL, WINDOWS_FILES_SHA256, "local files for Spark on Windows"
        )
        jars = [str(Path(jar).resolve()), properties.get(CLASS_PATH)]
        params = {
            **params,
            "properties": {
                "spark.hadoop.fs.file.impl": WINDOWS_FILES_CLASS,
                **properties,
                CLASS_PATH: os.pathsep.join(filter(None, jars)),
            },
        }
    environment["PYSPARK_SUBMIT_ARGS"] = shlex.join(
        [*_options(params), "pyspark-shell"]
    )
    return {**params, "environment": environment}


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
    if WINDOWS:  # Java does not read TZ there
        java = os.environ.get("JAVA_TOOL_OPTIONS", "")
        environment["JAVA_TOOL_OPTIONS"] = f"{java} -Duser.timezone=UTC".strip()
    log.info("spark-submit %s", params["main_file_uri"])
    # ``line`` is spark-submit and the job's own arguments, without a shell.
    result = subprocess.run(  # noqa: S603
        line,
        env=environment,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"spark-submit failed with exit code {result.returncode}:\n"
            f"{error_text(result.stderr + chr(10) + result.stdout)}"
        )
    return params["name"]
