# SQLite ingestion, with no cloud

An RDBMS ingestion pipeline that uses the pandas extraction engine (it has no
`dataproc_config`). On Airflow it is a regular DAG. With the `debussy` command
it also runs on a laptop or in CI with no cloud at all: a local folder stands
in for Cloud Storage and a DuckDB file for BigQuery.

From the repository root:

```bash
pip install -e ".[nocloud]"

# The source: a few rows of the sakila sample database.
python -c "import sqlite3; sqlite3.connect('sakila.db').executescript(open('examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql').read())"
export SQLITE_SAKILA_CONNECTION='{"path": "sakila.db"}'

debussy run examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml \
  --logical-date 2006-02-15 --data-interval-end 2006-02-16 \
  --storage-root .debussy/lake --warehouse .debussy/warehouse.duckdb
```

The run:

1. Creates the table `debussy_raw.sqlite_sakila_film_actor` in `.debussy/warehouse.duckdb`.
2. Extracts the rows of the run's window from SQLite to a Parquet file under
   `.debussy/lake/<raw vault bucket>/sqlite/sakila/film_actor/<partition>/`.
3. Loads that file into the table's `2006-02-15` partition, replacing it.

Query the result with DuckDB:

```bash
python -c "import duckdb; print(duckdb.connect('.debussy/warehouse.duckdb').sql('FROM debussy_raw.sqlite_sakila_film_actor'))"
```

Without `--storage-root` and `--warehouse`, the same command writes to Cloud
Storage and loads into BigQuery, with the credentials described in
`debussy.provider.gcp.credentials`. That needs the `gcp` extra as well.
