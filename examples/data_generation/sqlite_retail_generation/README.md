# Synthetic data, with no cloud

A `synthetic_to_rdbms` pipeline: it creates the tables of a small shop in a SQLite database, with primary and foreign keys, and writes customers, products, orders and their items. Each run adds the rows of its data interval and changes some of the older ones, as a real system does. [`sqlite_retail_ingestion`](../../data_ingestion/sqlite_retail_ingestion) then ingests the result as any other source.

The keys of this pipeline type are provisional in Debussy 2.0 ([contract](../../../docs/contract.md)). [Synthetic data](../../../docs/local.md#synthetic-data) explains them.

From the repository root, everything goes under the local home, `.debussy/local` (move it with `DEBUSSY__LOCAL__HOME`):

```bash
pip install -e ".[nocloud,synthetic]"

mkdir -p .debussy/local/data/sources
export RETAIL_WRITE_CONNECTION='{"path": ".debussy/local/data/sources/retail.db"}'
export RETAIL_CONNECTION="$RETAIL_WRITE_CONNECTION"

generation=examples/data_generation/sqlite_retail_generation/composition.yaml
ingestion=examples/data_ingestion/sqlite_retail_ingestion/composition.yaml

# The first day: the initial rows, then a full load.
debussy run $generation --data-interval-start 2026-01-01 --data-interval-end 2026-01-02
debussy run $ingestion --logical-date 2026-01-01 --data-interval-end 2026-01-02 --local

# The next one: its new rows and changes, then an incremental load.
debussy run $generation --data-interval-start 2026-01-02 --data-interval-end 2026-01-03
debussy run $ingestion --logical-date 2026-01-02 --data-interval-end 2026-01-03 --local
```

Run the days in order, from the pipeline's `start_date`. Running one again writes the same rows. The rows loaded each day:

```bash
python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('SELECT _ts_window_start, count(*) FROM debussy_raw.sqlite_retail_orders GROUP BY ALL ORDER BY ALL'))"
```

To start over, empty the tables with the parameter `reset`, and run the first day again:

```bash
debussy run $generation --data-interval-start 2026-01-01 --data-interval-end 2026-01-02 --param reset=true
```

## In a server's database

Change `target.type` to `mysql`, `postgresql` or `mssql`, install that extra too, and give the connection of an empty database of its own, with a user that may create tables:

```bash
export RETAIL_WRITE_CONNECTION='{"host": "localhost", "port": 5432, "user": "...", "password": "...", "database": "retail"}'
```

The descriptions of the tables and columns become comments there, which data catalogs read with the keys.
