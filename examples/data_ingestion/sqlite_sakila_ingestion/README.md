# SQLite ingestion, with no cloud

An RDBMS ingestion pipeline that uses the pandas extraction engine (it has no
`dataproc_config`). On Airflow it is a regular DAG. With the `debussy` command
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
