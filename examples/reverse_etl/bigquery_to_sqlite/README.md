# Reverse ETL from BigQuery to SQLite

The `reverse_etl_warehouse_to_rdbms` composition with `destination_type: sqlite`:
a query result in BigQuery goes back to a SQLite database file. It is the
quickest way to try the reverse ETL to a database, since the destination needs
no server.

The pipeline:

1. Appends the query result to the `reverse_etl` dataset (partitioned by
   `execution_date`).
2. Copies the run's rows to a table in the `temp` dataset and exports it to a
   Parquet file in the `reverse_etl_bucket`.
3. Loads the Parquet file into the SQLite table `synthetic_example`, replacing rows
   by primary key (`storage.to_rdbms`). The table is created on the first run.

Run it with the `debussy` command, from the repository root, with an
environment YAML that points to your project, datasets and bucket (see
`examples/environment.yaml`) and Google Cloud credentials
(`debussy.provider.cloud.gcp.credentials`):

```bash
pip install -e ".[gcp]"

mkdir -p .debussy/local/data/sources
export DEBUSSY__CONNECTION__SQLITE_REVERSE_ETL='{"type": "sqlite", "path": ".debussy/local/data/sources/reverse_etl.db"}'

debussy run examples/reverse_etl/bigquery_to_sqlite/composition.yaml --env my-environment.yaml

python -c "import sqlite3; print(sqlite3.connect('.debussy/local/data/sources/reverse_etl.db').execute('SELECT * FROM synthetic_example').fetchall())"
```

On Airflow, `sqlite_reverse_etl` is an Airflow connection of type `sqlite`
whose host is the database file, and the task writes with the provider's
`SqliteHook` (install `apache-airflow-providers-sqlite`).
