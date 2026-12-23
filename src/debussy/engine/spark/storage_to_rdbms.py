"""Write Parquet files into a relational database table with Spark.

It is the job the ``spark`` load engine of the reverse ETL to a database runs.

It is a Spark job file: a Spark runner (``debussy.core.contracts.actions.spark``)
runs it as the main file of a PySpark job, on whatever runs Spark (Dataproc,
a local ``spark-submit``...). It imports only ``pyspark`` and the standard
library, so it runs where Debussy is not installed. ``load`` is the same code
as a function, for tests and for jobs of your own.

The job writes a **staging** table, replaced on each run, with parallel JDBC
connections; the orchestrator then moves its rows into the destination in one
transaction (``rdbms.merge``) and drops it (``rdbms.drop_table``), so the
destination never holds part of a load.

Arguments, in order::

    driver jdbc_url credentials_uri input_uri staging_table [write_partitions [batch_size]]

* ``driver``: the JDBC driver class (``com.mysql.cj.jdbc.Driver``...). Its
  jar comes with the job's ``packages`` or the cluster's libraries.
* ``jdbc_url``: the JDBC URL, with ``{host}``, ``{jdbc_port|port}``, ``{database}`` or
  ``{path}`` filled from the credentials.
* ``credentials_uri``: a JSON file with the connection (``host``, ``port``,
  ``user``, ``password``, ``database``, ``path``...), written by the
  orchestrator before the job and deleted after (``credentials.stage``).
* ``input_uri``: the Parquet files, a path or a pattern with ``*``
  (``.../data-*.parquet``), read with Spark's own storage connector.
* ``staging_table``: ``<schema>.<table>`` or ``<table>``. On SQLite, which
  has no schemas, ``<schema>.<table>`` is the table ``<table>`` of the file
  ``<schema>.db`` next to the database, the file the pandas engine attaches
  as the schema.
* ``write_partitions`` (optional): the number of parallel connections; the
  data is repartitioned to it before the write. Empty or ``0``: Spark's own
  partitioning of the files. SQLite takes one writer at a time, so it always
  gets one.
* ``batch_size`` (optional): the rows per insert round trip (JDBC
  ``batchsize``).
"""

import json
import os
import posixpath
import sqlite3
import sys

SQLITE_DRIVER = "org.sqlite.JDBC"

#: The SQLite type of each Spark type, for the staging table the job creates
#: on SQLite (Spark has no SQLite dialect).
SQLITE_TYPES = {
    "string": "TEXT",
    "byte": "INTEGER",
    "short": "INTEGER",
    "integer": "INTEGER",
    "long": "INTEGER",
    "boolean": "INTEGER",
    "float": "REAL",
    "double": "REAL",
    "binary": "BLOB",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
    "timestamp_ntz": "TIMESTAMP",
}


def read_credentials(spark, credentials_uri: str) -> dict:
    """The connection in the JSON file at ``credentials_uri``."""
    text = spark.read.text(credentials_uri, wholetext=True).first()[0]
    return json.loads(text)


def sqlite_target(credentials: dict, table: str) -> tuple[dict, str]:
    """The credentials and table name to write ``table`` on SQLite.

    A ``<schema>.<table>`` goes to the file ``<schema>.db`` next to the database, as
    ``<table>``.
    """
    schema, _, name = table.rpartition(".")
    if not schema:
        return credentials, table
    path = credentials.get("path") or credentials.get("database") or ""
    folder = posixpath.dirname(path)
    return {**credentials, "path": posixpath.join(folder, f"{schema}.db")}, name


def create_sqlite_table(path: str, table: str, schema) -> None:
    """Create the empty ``table`` in the SQLite file ``path``, replacing it.

    Its columns are those of the Spark ``schema``. Spark 4 has no SQLite dialect: it
    cannot tell a missing table from an error, so the job creates the staging table
    itself and appends to it.
    """
    columns = ", ".join(
        f'"{field.name}" {SQLITE_TYPES.get(field.dataType.typeName(), "NUMERIC")}'
        for field in schema.fields
    )
    connection = sqlite3.connect(path)
    try:
        connection.execute(f'DROP TABLE IF EXISTS "{table}"')
        connection.execute(f'CREATE TABLE "{table}" ({columns})')
        connection.commit()
    finally:
        connection.close()


def load(
    spark,
    driver: str,
    jdbc_url: str,
    input_uri: str,
    staging_table: str,
    user: str | None = None,
    password: str | None = None,
    write_partitions: int | None = None,
    batch_size: int | None = None,
) -> int:
    """Read the Parquet files at ``input_uri`` and write them into ``staging_table``.

    It writes over JDBC, replacing the table. Returns the number of rows.
    """
    frame = spark.read.parquet(input_uri)
    mode = "overwrite"
    if driver == SQLITE_DRIVER:
        # SQLite takes one writer at a time.
        frame, write_partitions = frame.coalesce(1), None
        create_sqlite_table(
            jdbc_url.removeprefix("jdbc:sqlite:"), staging_table, frame.schema
        )
        mode = "append"
    elif write_partitions:
        frame = frame.repartition(int(write_partitions))
    writer = (
        frame.write.format("jdbc")
        .mode(mode)
        .option("url", jdbc_url)
        .option("dbtable", staging_table)
        .option("driver", driver)
    )
    if user is not None:
        writer = writer.option("user", user)
    if password is not None:
        writer = writer.option("password", password)
    if driver == SQLITE_DRIVER:
        # Timestamps as text, as the pandas engine writes them, instead of the
        # driver's default milliseconds since the epoch.
        writer = writer.option("date_class", "TEXT").option(
            "date_string_format", "yyyy-MM-dd HH:mm:ss.SSS"
        )
    if batch_size:
        writer = writer.option("batchsize", str(int(batch_size)))
    if write_partitions:
        writer = writer.option("numPartitions", str(int(write_partitions)))
    try:
        writer.save()
    except Exception as error:
        clear = missing_driver(error, driver)
        if clear is None:
            raise
        raise clear from error
    return frame.count()


#: Secret Spark properties (storage credentials) that the local runner passes
#: in the environment, never on the command line
#: (``debussy.provider.cloud.nocloud.spark``).
SECRET_PROPERTIES_VARIABLE = "DEBUSSY__SPARK__SECRET_PROPERTIES"  # noqa: S105 (a name)


def with_secret_properties(builder):
    """``builder`` with the secret properties of the environment, if any."""
    for key, value in json.loads(
        os.environ.get(SECRET_PROPERTIES_VARIABLE) or "{}"
    ).items():
        builder = builder.config(key, value)
    return builder


def main(argv: list[str]) -> None:
    from pyspark.sql import SparkSession

    driver, jdbc_url, credentials_uri, input_uri, staging_table = argv[:5]
    write_partitions = int(argv[5]) if len(argv) > 5 and argv[5] else None
    batch_size = int(argv[6]) if len(argv) > 6 and argv[6] else None
    # UTC, as the pandas engine writes timestamps: a laptop's local zone
    # would shift them.
    spark = (
        with_secret_properties(SparkSession.builder.appName("debussy-storage-to-rdbms"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    credentials = read_credentials(spark, credentials_uri)
    if driver == SQLITE_DRIVER:
        credentials, staging_table = sqlite_target(credentials, staging_table)
    rows = load(
        spark,
        driver=driver,
        jdbc_url=jdbc_url.format_map(_Missing(credentials)),
        input_uri=input_uri,
        staging_table=staging_table,
        user=credentials.get("user"),
        password=credentials.get("password"),
        write_partitions=write_partitions,
        batch_size=batch_size,
    )
    print(f"Wrote {rows} rows into {staging_table}")
    spark.stop()


class _Missing(dict):
    """A mapping that fills the URL's placeholders from the credentials.

    See ``debussy.engine.spark.jdbc``. ``{a|b|c}`` takes the first of the keys ``a``,
    ``b``... that the credentials have; when none, a last part that is not a key name is
    the default (``{jdbc_port|27839}``, ``{jdbc_options|}``). A placeholder it cannot
    fill stays as it is.
    """

    def __missing__(self, key):
        parts = key.split("|")
        for part in parts:
            if part in self and self[part] not in (None, ""):
                return self[part]
        if len(parts) > 1 and not parts[-1].isidentifier():
            return parts[-1]
        return "{" + key + "}"


def missing_driver(error: Exception, driver: str) -> Exception | None:
    """A clear error when ``error`` says the JDBC ``driver`` is not on the classpath.

    Else None.
    """
    text = str(error)
    if "ClassNotFoundException" in text or "No suitable driver" in text:
        return RuntimeError(
            f"The JDBC driver {driver} is not on Spark's classpath: add its Maven "
            "coordinate (group:artifact:version) to the pipeline's engine.packages, "
            "for example com.ingres.jdbc:iijdbc:12.1-4.6.5 for Ingres "
            "(debussy.engine.spark.jdbc.driver_artifacts() lists them)"
        )
    return None


if __name__ == "__main__":
    main(sys.argv[1:])
