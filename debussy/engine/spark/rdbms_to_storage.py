"""Extract a relational database query to Parquet files with Spark: the job
the ``spark`` extraction engine of the RDBMS ingestion runs.

It is a Spark job file: a Spark runner (``debussy.core.spark``) runs it as
the main file of a PySpark job, on whatever runs Spark (Dataproc, a local
``spark-submit``...). It imports only ``pyspark`` and the standard library,
so it runs where Debussy is not installed. ``extract`` is the same code as a
function, for tests and for jobs of your own.

Arguments, in order::

    driver jdbc_url credentials_uri query load_timestamp output_uri

* ``driver``: the JDBC driver class (``com.mysql.cj.jdbc.Driver``...). Its
  jar comes with the job's ``packages`` or the cluster's libraries.
* ``jdbc_url``: the JDBC URL, with ``{host}``, ``{port}``, ``{database}`` or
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

Each row gets ``_hash_key``, the MD5 of its non-null values concatenated as
text, as the pandas engine does (``debussy.engine.pandas.rdbms``).
"""

import json
import sys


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
) -> None:
    """Read ``query`` over JDBC, add ``_hash_key`` and write Parquet files to
    ``output_uri``, replacing its files."""
    from pyspark.sql import functions as F

    spark.sparkContext._jsc.hadoopConfiguration().set(
        "mapreduce.fileoutputcommitter.marksuccessfuljobs", "false"
    )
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
    frame = reader.load()
    frame = frame.withColumn("_hash_key", F.md5(F.concat_ws("", *frame.columns)))
    frame.write.format("parquet").mode("overwrite").save(output_uri)


def main(argv: list[str]) -> None:
    from pyspark.sql import SparkSession

    driver, jdbc_url, credentials_uri, query, _load_timestamp, output_uri = argv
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
    )
    spark.stop()


class _Missing(dict):
    """A mapping that leaves a placeholder it cannot fill as it is."""

    def __missing__(self, key):
        return "{" + key + "}"


if __name__ == "__main__":
    main(sys.argv[1:])
