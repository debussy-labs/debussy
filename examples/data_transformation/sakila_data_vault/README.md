# A data vault from three databases, then a star schema

Two `sql_transformation` pipelines, for a company whose data is spread over several systems. Each database has a part of sakila, and none has the whole:

| Database | What it knows | Ingestion |
| --- | --- | --- |
| MySQL | films and their categories, addresses, rentals | [`mysql_sakila_ingestion`](../../data_ingestion/mysql_sakila_ingestion) |
| PostgreSQL | the names of the categories | [`postgresql_sakila_ingestion`](../../data_ingestion/postgresql_sakila_ingestion) |
| SQL Server | stores and their inventory | [`mssql_sakila_ingestion`](../../data_ingestion/mssql_sakila_ingestion) |

```mermaid
flowchart LR
  mysql[(MySQL)] --> raw[Raw tables]
  postgresql[(PostgreSQL)] --> raw
  mssql[(SQL Server)] --> raw
  raw --> vault["sakila_data_vault<br/>trusted dataset"]
  vault --> star["sakila_star_schema<br/>refined dataset"]
```

1. `sakila_data_vault`, in this folder, reconciles the three in the trusted dataset (`DEBUSSY__TRUSTED_DATASET`): a **hub** for each key, from every source that knows it; a **link** for each relation between keys; and a **satellite** with every version of what a source says about a key.
2. [`sakila_star_schema`](../sakila_star_schema) reads only the vault, and writes `sakila_dim_film`, `sakila_dim_store` and `sakila_fact_rental` in the refined dataset (`DEBUSSY__REFINED_DATASET`). A rental is in MySQL, and its film and store come from SQL Server.

For a single source, a vault is more than you need: see [`retail_star_schema`](../retail_star_schema).

## Run it with no database

[`raw_sample.sql`](raw_sample.sql) has a few rows of the raw tables. From the repository root (`pip install -e ".[nocloud]"`):

```bash
mkdir -p .debussy/local/data
python -c "import duckdb, sys; duckdb.connect(sys.argv[1]).execute(open(sys.argv[2]).read())" \
  .debussy/local/data/warehouse.duckdb examples/data_transformation/sakila_data_vault/raw_sample.sql

debussy run examples/data_transformation/sakila_data_vault/composition.yaml --local
debussy run examples/data_transformation/sakila_star_schema/composition.yaml --local

python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('SELECT * FROM debussy_refined.sakila_dim_film ORDER BY film_id'))"
```

Film 4 is in the inventory of SQL Server, and MySQL does not know it yet: it is in the hub, and the dimension has it with no title.

With the databases, run the three ingestions first, the daily and the hourly one of MySQL. On BigQuery or Actian, use `--env <your environment>` instead of `--local`.

## How this vault is made

- **It is built again on every run**, since a `sql_transformation` replaces its tables. The history comes from the raw tables, which keep every version of a row: keep them, or the vault loses it.
- **The keys are the ones of the databases, not hashes of them**, so that the SQL suits every warehouse. The three copies of sakila share their numbers. When two of your systems number the same thing differently, use the key that both know, such as a document or a code, or add the system to the key.
- `load_date` is when the ingestion ran, and `record_source` the raw table.
- **The two pipelines do not wait for each other**: schedule the vault for after the ingestions end, and the star for after the vault.
