# SQL transformation, without dbt

A `sql_transformation` pipeline: each movement writes one table, from a `SELECT` that
may join any others, on the warehouse. From the raw table `sqlite_sakila_film_actor`, which the
[`sqlite_sakila_ingestion`](../../data_ingestion/sqlite_sakila_ingestion) example loads, it
writes two tables in the trusted dataset (`DEBUSSY__TRUSTED_DATASET`):

- `sakila_film_actor`: the last version of each row, since a raw table keeps them all
  ([`film_actor.sql`](film_actor.sql));
- `sakila_films_per_actor`: the number of films of each actor. Its SQL names the table
  above, so it runs after it, although it comes first in the YAML.

A run replaces the tables, so running it again gives the same rows.

Run it after the ingestion, from the repository root, in the same local home
(`.debussy/local`, `pip install -e ".[nocloud]"`):

```bash
mkdir -p .debussy/local/data/sources
python -c "import sqlite3, sys; sqlite3.connect(sys.argv[1]).executescript(open(sys.argv[2]).read())" \
  .debussy/local/data/sources/sakila.db examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql
export SQLITE_SAKILA_CONNECTION='{"path": ".debussy/local/data/sources/sakila.db"}'

debussy run examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml \
  --logical-date 2006-02-15 --data-interval-end 2006-02-16 --local
debussy plan examples/data_transformation/sakila_sql_transformation/composition.yaml --format tree
debussy run examples/data_transformation/sakila_sql_transformation/composition.yaml --local

python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('SELECT * FROM debussy_trusted.sakila_films_per_actor ORDER BY actor_id'))"
```

On BigQuery or Actian, run both with `--env <your environment>` instead of `--local`.

See [SQL transformations](../../../docs/local.md#sql-transformations).
