"""Extract a relational database query to Parquet files with Spark: the job
the ``spark`` extraction engine of the RDBMS ingestion runs.

It is a Spark job file: a Spark runner (``debussy.core.contracts.actions.spark``) runs it as
the main file of a PySpark job, on whatever runs Spark (Dataproc, a local
``spark-submit``...). It imports only ``pyspark`` and the standard library,
so it runs where Debussy is not installed. ``extract`` is the same code as a
function, for tests and for jobs of your own.

Arguments, in order::

    driver jdbc_url credentials_uri query load_timestamp output_uri [column_types]

* ``driver``: the JDBC driver class (``com.mysql.cj.jdbc.Driver``...). Its
  jar comes with the job's ``packages`` or the cluster's libraries.
* ``jdbc_url``: the JDBC URL, with ``{host}``, ``{jdbc_port|port}``, ``{database}`` or
  ``{path}`` filled from the credentials.
* ``credentials_uri``: a JSON file with the connection (``host``, ``port``,
  ``user``, ``password``, ``database``, ``path``...). The orchestrator writes
  it before the job and deletes it after (``credentials.stage``), so no
  secret is part of the job's definition. Spark reads it with its own storage
  connector (``gs://``, ``s3a://``, ``abfss://``, a local path...).
* ``query``: the extraction query.
* ``load_timestamp``: the run's timestamp (kept for jobs of your own; the
  load metadata is added downstream).
* ``output_uri``: where the Parquet files go. Its files are replaced.
* ``column_types`` (optional): a JSON object mapping column names to the
  types of the raw table (``TIMESTAMP``, ``INT64``...). Those columns are cast
  before writing, so the Parquet files carry the types the table expects
  whatever the driver returns: SQLite, for one, returns timestamps as text,
  which BigQuery refuses to load into a ``TIMESTAMP`` column.

Each row gets ``_hash_key``, the MD5 of its non-null values concatenated as
text, as the pandas engine does (``debussy.engine.pandas.rdbms``), computed
before the casts, as there.
"""

import json
import sys

#: The Spark SQL type each raw table type is cast to, as the pandas engine
#: does with Arrow types. Types not listed (nested, geographic...) are left
#: as the driver returns them.
SPARK_TYPES = {
    "STRING": "string",
    "INT64": "bigint",
    "INTEGER": "bigint",
    "FLOAT64": "double",
    "FLOAT": "double",
    "BOOL": "boolean",
    "BOOLEAN": "boolean",
    "DATE": "date",
    "DATETIME": "timestamp_ntz",
    "TIMESTAMP": "timestamp",
}


def read_credentials(spark, credentials_uri: str) -> dict:
    """The connection in the JSON file at ``credentials_uri``."""
    text = spark.read.text(credentials_uri, wholetext=True).first()[0]
    return json.loads(text)


def extract(
    spark,
    driver: str,
    jdbc_url: str,
    query: str,
    output_uri: str,
    user: str | None = None,
    password: str | None = None,
    column_types: dict[str, str] | None = None,
) -> None:
    """Read ``query`` over JDBC, add ``_hash_key``, cast the columns of
    ``column_types`` and write Parquet files to ``output_uri``, replacing its
    files."""
    from pyspark.sql import functions as F

    spark.sparkContext._jsc.hadoopConfiguration().set(
        "mapreduce.fileoutputcommitter.marksuccessfuljobs", "false"
    )
    # Microseconds, as the pandas engine writes, instead of the legacy INT96.
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    reader = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("query", query)
        .option("driver", driver)
    )
    if user is not None:
        reader = reader.option("user", user)
    if password is not None:
        reader = reader.option("password", password)
    try:
        frame = reader.load()
    except Exception as error:
        clear = missing_driver(error, driver)
        if clear is None:
            raise
        raise clear from error
    frame = frame.withColumn("_hash_key", F.md5(F.concat_ws("", *frame.columns)))
    frame = cast_columns(frame, column_types or {})
    frame.write.format("parquet").mode("overwrite").save(output_uri)


def cast_columns(frame, column_types: dict[str, str]):
    """``frame`` with the columns of ``column_types`` cast to the Spark types
    of their raw table types (``SPARK_TYPES``). Columns that are not in
    ``frame``, and types without a Spark counterpart, are left alone. Text
    timestamps without a time zone are read in the session's zone (UTC)."""
    from pyspark.sql import functions as F

    present = {name.lower(): name for name in frame.columns}
    for name, table_type in column_types.items():
        spark_type = SPARK_TYPES.get(str(table_type).upper())
        column = present.get(name.lower())
        if spark_type is None or column is None:
            continue
        frame = frame.withColumn(column, F.col(column).cast(spark_type))
    return frame


def main(argv: list[str]) -> None:
    from pyspark.sql import SparkSession

    driver, jdbc_url, credentials_uri, query, _load_timestamp, output_uri = argv[:6]
    column_types = json.loads(argv[6]) if len(argv) > 6 and argv[6] else {}
    # UTC, as the pandas engine reads timestamps without a time zone: a
    # laptop's local zone would shift them.
    spark = (
        SparkSession.builder.appName("debussy-rdbms-to-storage")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    credentials = read_credentials(spark, credentials_uri)
    extract(
        spark,
        driver=driver,
        jdbc_url=jdbc_url.format_map(_Missing(credentials)),
        query=query,
        output_uri=output_uri,
        user=credentials.get("user"),
        password=credentials.get("password"),
        column_types=column_types,
    )
    spark.stop()


class _Missing(dict):
    """A mapping that fills the URL's placeholders from the credentials
    (``debussy.engine.spark.jdbc``). ``{a|b|c}`` takes the first of the keys
    ``a``, ``b``... that the credentials have; when none, a last part that is
    not a key name is the default (``{jdbc_port|27839}``, ``{jdbc_options|}``).
    A placeholder it cannot fill stays as it is."""

    def __missing__(self, key):
        parts = key.split("|")
        for part in parts:
            if part in self and self[part] not in (None, ""):
                return self[part]
        if len(parts) > 1 and not parts[-1].isidentifier():
            return parts[-1]
        return "{" + key + "}"


def missing_driver(error: Exception, driver: str) -> Exception | None:
    """A clear error when ``error`` says the JDBC ``driver`` is not on the
    classpath, else None."""
    text = str(error)
    if "ClassNotFoundException" in text or "No suitable driver" in text:
        return RuntimeError(
            f"The JDBC driver {driver} is not on Spark's classpath: add its Maven "
            "coordinate (group:artifact:version) to the pipeline's engine.packages, "
            "for example com.ingres.jdbc:iijdbc:12.1-4.6.5 for Ingres "
            "(debussy.engine.spark.jdbc.DRIVER_ARTIFACTS lists them)"
        )
    return None


if __name__ == "__main__":
    main(sys.argv[1:])
