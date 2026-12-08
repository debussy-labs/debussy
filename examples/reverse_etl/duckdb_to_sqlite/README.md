# Reverse ETL from DuckDB to SQLite

A round trip with no cloud, the reverse of
[`sqlite_sakila_ingestion`](../../data_ingestion/sqlite_sakila_ingestion): the
ingestion loads `film_actor` from the SQLite sakila database into DuckDB, and
this pipeline sends an aggregate of it, the number of films per actor, back to
SQLite, in the table `reverse_etl.films_per_actor`.

The pipeline (`reverse_etl_warehouse_to_rdbms`, `destination_type: sqlite`):

1. Appends the query result to the reverse ETL schema, partitioned by
   `execution_date`.
2. Copies the run's rows to the temp schema and exports them to a Parquet file
   in the `reverse_etl_bucket`.
3. Loads the Parquet file into `reverse_etl.films_per_actor`
   (`storage.to_rdbms`). SQLite has no schemas, so Debussy writes the
   `reverse_etl` schema to the file `reverse_etl.db` next to `sakila.db` and
   attaches it under that name. The file and the table are created on the
   first run; a table with a primary key gets its rows replaced by key.

The queries name their tables with `${DEBUSSY__RAW_DATASET}` and
`${DEBUSSY__REVERSE_ETL_DATASET}`, so they follow the environment.

Run it after the ingestion, from the repository root, in the same local home
(`.debussy/local`, `pip install -e ".[nocloud]"`):

```bash
mkdir -p .debussy/local/data/sources
python -c "import sqlite3, sys; sqlite3.connect(sys.argv[1]).executescript(open(sys.argv[2]).read())" \
  .debussy/local/data/sources/sakila.db examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql
export SQLITE_SAKILA_CONNECTION='{"path": ".debussy/local/data/sources/sakila.db"}'
export DEBUSSY__CONNECTION__SQLITE_REVERSE_ETL='{"type": "sqlite", "path": ".debussy/local/data/sources/sakila.db"}'

debussy run examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml \
  --logical-date 2006-02-15 --data-interval-end 2006-02-16 --local
debussy run examples/reverse_etl/duckdb_to_sqlite/composition.yaml \
  --logical-date 2022-01-01 --local

python -c "import sqlite3; print(sqlite3.connect('.debussy/local/data/sources/reverse_etl.db').execute('SELECT * FROM films_per_actor').fetchall())"
```

On Airflow, `sqlite_reverse_etl` is an Airflow connection of type `sqlite`
whose host is the database file (install `apache-airflow-providers-sqlite`).
