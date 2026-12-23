"""Extract a relational database query to Parquet files with Spark.

It is the job the ``spark`` extraction engine of the RDBMS ingestion runs.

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
  Spark SQL types of the raw table's columns (``timestamp``, ``bigint``...,
  ``debussy.engine.casts``). Those columns are cast
  before writing, so the Parquet files carry the types the table expects
  whatever the driver returns: SQLite, for one, returns timestamps as text,
  which BigQuery refuses to load into a ``TIMESTAMP`` column. A time finer than
  microseconds, which Spark's timestamps do not hold, has its ISO SQL type
  (``TIMESTAMP(7)``): it is read from the driver and written as text. So is a
  ``TIME``, which Spark does not have and reads with milliseconds, and
  ``TIME AS TIMESTAMP`` is one written as a timestamp of 1970-01-01.

Each row gets ``_hash_key``, the MD5 of its non-null values concatenated as
text, as the pandas engine does (``debussy.engine.pandas.rdbms``), computed
before the casts, as there.
"""

import json
import logging
import os
import re
import sys

log = logging.getLogger(__name__)

#: The types of ``column_types`` for a time of day.
TIME, TIME_AS_TIMESTAMP = "TIME", "TIME AS TIMESTAMP"
#: The ISO SQL types of ``column_types`` finer than microseconds, written as text.
EXACT_TIME = re.compile(r"TIME(?:STAMP)?\((\d)\)( WITH TIME ZONE)?")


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
    """Read ``query`` over JDBC, add ``_hash_key`` and write Parquet files.

    It also casts the columns of ``column_types``. The files go to ``output_uri``,
    replacing its files.
    """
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
    kinds = column_types or {}
    times = [name for name, kind in kinds.items() if kind in (TIME, TIME_AS_TIMESTAMP)]
    exact = [name for name, kind in kinds.items() if EXACT_TIME.fullmatch(kind)]
    if times or exact:
        # Spark ignores the names the query does not have.
        columns = ", ".join(
            f"`{name.replace('`', '``')}` STRING" for name in times + exact
        )
        reader = reader.option("customSchema", columns)
    try:
        frame = reader.load()
    except Exception as error:
        clear = missing_driver(error, driver)
        if clear is None:
            raise
        raise clear from error
    warn_lost_digits(frame, times)
    frame = frame.withColumn("_hash_key", F.md5(F.concat_ws("", *frame.columns)))
    frame = cast_columns(frame, column_types or {})
    delete_folder_with_colon(spark, output_uri)
    frame.write.format("parquet").mode("overwrite").save(output_uri)


def delete_folder_with_colon(spark, uri: str) -> None:
    """Delete the folder ``uri`` if its name has a ``:``, which Spark cannot overwrite.

    Spark reads such a name as a relative URI and refuses it, but only when the folder
    exists. It deletes the other folders itself, after more checks of what it writes.
    """
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    if ":" in path.getName():
        configuration = spark.sparkContext._jsc.hadoopConfiguration()
        path.getFileSystem(configuration).delete(path, True)


def warn_lost_digits(frame, times: list[str]) -> None:
    """Warn about the times of the source with more digits than microseconds.

    ``times`` are the columns with a time of day, which are read as text.
    """
    times = [name.lower() for name in times]
    lost = [
        field.name
        for field in frame.schema
        if (
            field.dataType.typeName().startswith("timestamp")
            or field.name.lower() in times
        )
        and field.metadata.get("scale", 0) > 6
    ]
    if lost:
        log.warning(
            "The source has more than 6 digits of fractional seconds in %s, and the "
            "others are lost. To keep them, declare the digits in the column's type, as "
            "TIMESTAMP(7), on a warehouse that holds them",
            ", ".join(lost),
        )


#: What makes a time as a database writes it the text of the file: pattern -> replacement.
#: ``debussy.engine.pandas.rdbms`` has the same.
_EXACT_TEXT = (
    (r"^(\d{4}-\d{2}-\d{2})T", "$1 "),
    (r"^(\d{4}-\d{2}-\d{2})$", "$1 00:00:00"),
    (r"\s*Z$", "+00:00"),
    (r"\s+([+-]\d{2}:\d{2})$", "$1"),
)
#: A timestamp without a time zone is in UTC.
_EXACT_UTC = (r"^(\d{4}-\d{2}-\d{2} [\d:.]+)$", "$1+00:00")


def exact_time(column, digits: str, zone: str | None):
    """The text ``column`` as the file has a time with ``digits`` fractional digits."""
    from pyspark.sql import functions as F

    rules = (*_EXACT_TEXT, (rf"(:\d{{2}}\.\d{{{digits}}})\d+", "$1"))
    if zone:
        rules += (_EXACT_UTC,)
    for pattern, replacement in rules:
        column = F.regexp_replace(column, pattern, replacement)
    return column


def cast_columns(frame, column_types: dict[str, str]):
    """``frame`` with the columns of ``column_types`` cast to those Spark SQL types.

    Columns that are not in ``frame`` are left out. Text timestamps without a time zone
    are read in the session's zone (UTC). A number or a text a decimal or integer type
    cannot hold exactly is an error, as in the pandas engine; only a floating point
    number is rounded, to the scale of a decimal.
    """
    from pyspark.sql import functions as F

    present = {name.lower(): name for name in frame.columns}
    for name, spark_type in column_types.items():
        column = present.get(name.lower())
        if column is None:
            continue
        exact = EXACT_TIME.fullmatch(spark_type)
        if exact:
            text = F.col(column).cast("string")
            frame = frame.withColumn(column, exact_time(text, *exact.groups()))
            continue
        if spark_type in (TIME, TIME_AS_TIMESTAMP):
            text = exact_time(F.col(column).cast("string"), "6", None)
            if spark_type == TIME_AS_TIMESTAMP:
                text = F.regexp_replace(text, r"^(\d{1,2}:)", "1970-01-01 $1")
                text = text.cast("timestamp_ntz")
            frame = frame.withColumn(column, text)
            continue
        cast = F.col(column).cast(spark_type)
        if spark_type.startswith(("decimal", "smallint", "int", "bigint")):
            source = frame.schema[column].dataType.typeName()
            cast = exact_number(column, cast, source, spark_type)
        frame = frame.withColumn(column, cast)
    return frame


#: The types of a column as the JDBC driver returned it, before the cast, whose values
#: ``exact_number`` compares with the result. They are known only while the job runs, and
#: the job cannot import ``debussy.engine.casts``, which picks the types to cast *to*
#: before the job is submitted: Debussy is not installed where it runs.
EXACT_NUMBERS = ("byte", "short", "integer", "long", "decimal")
#: Compared only with an integer: a decimal rounds them to its scale.
FLOATS = ("float", "double")


def exact_number(column: str, cast, source: str, spark_type: str):
    """``cast``, failing the job on a value that does not fit ``spark_type``.

    ``source`` is the type name of the column. Spark alone rounds the extra decimal
    places and, without its ANSI mode (the default before Spark 4), turns an overflow
    into NULL or another number.
    """
    from pyspark.sql import functions as F

    value = F.col(column)
    lost = cast.isNull()
    to_decimal = spark_type.startswith("decimal")
    if source in EXACT_NUMBERS or (source in FLOATS and not to_decimal):
        lost = lost | (cast != value)
    elif source == "string" and to_decimal:
        scale = int(spark_type.rstrip(")").split(",")[1])
        places = F.regexp_extract(value, r"\.([0-9]*?)0*\s*$", 1)
        lost = lost | (F.length(places) > scale)
    message = F.concat(
        F.lit(f"Column {column}: a value does not fit in {spark_type}: "),
        value.cast("string"),
    )
    return F.when(
        value.isNotNull() & lost, F.raise_error(message).cast(spark_type)
    ).otherwise(cast)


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

    driver, jdbc_url, credentials_uri, query, _load_timestamp, output_uri = argv[:6]
    column_types = json.loads(argv[6]) if len(argv) > 6 and argv[6] else {}
    # UTC, as the pandas engine reads timestamps without a time zone: a
    # laptop's local zone would shift them.
    spark = (
        with_secret_properties(SparkSession.builder.appName("debussy-rdbms-to-storage"))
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
