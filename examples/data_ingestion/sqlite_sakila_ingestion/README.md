# SQLite ingestion, with no cloud

An RDBMS ingestion pipeline that uses the pandas extraction engine (it has no
`spark_config`; `composition_spark.yaml` is the same pipeline with Spark). On Airflow it is a regular DAG. With the `debussy` command
it also runs on a laptop or in CI with no cloud at all: a local folder stands
in for cloud storage and a DuckDB file for the warehouse.

From the repository root, everything goes under the local home,
`.debussy/local` (move it with `DEBUSSY__LOCAL__HOME`):

```bash
pip install -e ".[nocloud]"

# The source: a few rows of the sakila sample database.
mkdir -p .debussy/local/data/sources
python -c "import sqlite3, sys; sqlite3.connect(sys.argv[1]).executescript(open(sys.argv[2]).read())" \
  .debussy/local/data/sources/sakila.db examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql
export SQLITE_SAKILA_CONNECTION='{"path": ".debussy/local/data/sources/sakila.db"}'

debussy run examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml \
  --logical-date 2006-02-15 --data-interval-end 2006-02-16 --local
```

`--local` runs with no cloud in the local home: `.debussy/local/data/storage` stands
in for cloud storage and `.debussy/local/data/warehouse.duckdb` is the warehouse
(`--storage-root` and `--warehouse` pick other places). The run:

1. Creates the table `debussy_raw.sqlite_sakila_film_actor` in the DuckDB file.
2. Extracts the rows of the run's window from SQLite to a Parquet file under
   `.debussy/local/data/storage/<raw vault bucket>/sqlite/sakila/film_actor/<partition>/`.
3. Loads that file into the table's `2006-02-15` partition, replacing it.
4. Writes the run summary to `.debussy/local/runs/sqlite_sakila_ingestion/`.

Query the result with DuckDB:

```bash
python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('FROM debussy_raw.sqlite_sakila_film_actor'))"
```

Without `--local`, the same command runs on the environment's warehouse: on
GCP it writes to Cloud Storage and loads into BigQuery, with the credentials
described in `debussy.provider.gcp.credentials`. That needs the `gcp` extra as
well.

## The same pipeline with Spark

`composition_spark.yaml` extracts with the Spark engine instead of pandas, on
the `local` runner (`spark-submit` on this machine). It needs Java 17 or 21
and the `spark` extra:

```bash
pip install -e ".[nocloud,spark]"
java -version   # Java 17 or 21

debussy run examples/data_ingestion/sqlite_sakila_ingestion/composition_spark.yaml \
  --logical-date 2006-02-15 --data-interval-end 2006-02-16 --local
```

The first run downloads the SQLite JDBC driver from Maven Central
(`spark_config.packages`). The run stages the source connection as a temporary
file under `.debussy/local/data/storage/<staging bucket>/debussy/credentials/`,
which the Spark job reads and a last task deletes. Without `--local`, with a GCP
environment, the same command writes to Cloud Storage and loads BigQuery: the
runner adds the Cloud Storage connector (downloaded once into
`.debussy/local/cache/jars/`) with the environment's credentials. On a
cluster, the pipeline needs no change but `spark_config.runner` (or the environment's
`engines.spark.runner`): see [docs/local.md](../../../docs/local.md#rdbms-ingestion-with-spark).
