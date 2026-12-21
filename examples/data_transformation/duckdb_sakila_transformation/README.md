# dbt transformation with no cloud (DuckDB)

A `dbt_transformation` pipeline that runs dbt-duckdb on the DuckDB warehouse: it
builds `films_per_actor` (the number of films of each actor) from the raw table
`sqlite_sakila_film_actor`, which the
[`sqlite_sakila_ingestion`](../../data_ingestion/sqlite_sakila_ingestion) example
loads.

- The profile (`sakila_dbt/profiles.yml`) has no `path`: Debussy fills in the
  warehouse file of the run (`--warehouse`, `--local`, or the local home's).
- The model reads the raw dataset (`DEBUSSY__RAW_DATASET`, default `debussy_raw`) and
  writes to the refined one (`DEBUSSY__REFINED_DATASET`, default `debussy_refined`).
- It stamps each row with the run's `logical_date`, which Debussy passes to dbt as a
  var, as Airflow does.

Debussy runs `dbt run` only, so dbt tests in the project would not run in the
pipeline: run `dbt test` or `dbt build` in the project's folder for those.

Run it after the ingestion, from the repository root, in the same local home
(`.debussy/local`, `pip install -e ".[dbt-duckdb]"`):

```bash
mkdir -p .debussy/local/data/sources
python -c "import sqlite3, sys; sqlite3.connect(sys.argv[1]).executescript(open(sys.argv[2]).read())" \
  .debussy/local/data/sources/sakila.db examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql
export SQLITE_SAKILA_CONNECTION='{"path": ".debussy/local/data/sources/sakila.db"}'

debussy run examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml \
  --logical-date 2006-02-15 --data-interval-end 2006-02-16 --local
debussy run examples/data_transformation/duckdb_sakila_transformation/composition.yaml \
  --logical-date 2022-01-01 --local

python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('SELECT * FROM debussy_refined.films_per_actor'))"
```

If dbt fails with "Could not set lock on file", another program (a DuckDB UI or
shell, DBeaver) has `warehouse.duckdb` open: close it and run again.

See [dbt transformations](../../../docs/local.md#dbt-transformations).
