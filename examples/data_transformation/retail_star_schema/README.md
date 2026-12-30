# A star schema from one source, without dbt

A `sql_transformation` pipeline: each movement writes one table, from a `SELECT` that may join any others, on the warehouse. It goes from the raw tables of the [`sqlite_retail_ingestion`](../../data_ingestion/sqlite_retail_ingestion) example to a dimensional model, in two layers:

| Dataset | Tables | What they are |
| --- | --- | --- |
| trusted (`DEBUSSY__TRUSTED_DATASET`) | `retail_customers`, `retail_products`, `retail_orders`, `retail_order_items` | The last version of each row, since a raw table keeps them all |
| refined (`DEBUSSY__REFINED_DATASET`) | `retail_dim_customer`, `retail_dim_product`, `retail_fact_sales` | Joins and business rules, for reports |

The fact comes first in the YAML and runs last: Debussy finds in its SQL the tables that it reads. A run replaces the tables, so running it again gives the same rows.

Run it after the ingestion, from the repository root. The source is [synthetic](../../data_generation/sqlite_retail_generation), so nothing else is needed:

```bash
pip install -e ".[nocloud,synthetic]"

mkdir -p .debussy/local/data/sources
export RETAIL_WRITE_CONNECTION='{"path": ".debussy/local/data/sources/retail.db"}'
export RETAIL_CONNECTION="$RETAIL_WRITE_CONNECTION"

debussy run examples/data_generation/sqlite_retail_generation/composition.yaml \
  --data-interval-start 2026-01-01 --data-interval-end 2026-01-02
debussy run examples/data_ingestion/sqlite_retail_ingestion/composition.yaml \
  --logical-date 2026-01-01 --data-interval-end 2026-01-02 --local

debussy plan examples/data_transformation/retail_star_schema/composition.yaml --format tree
debussy run examples/data_transformation/retail_star_schema/composition.yaml --local

python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('SELECT segment, sum(amount) AS sales FROM debussy_refined.retail_fact_sales JOIN debussy_refined.retail_dim_customer USING (customer_id) GROUP BY ALL ORDER BY sales DESC'))"
```

Generate and ingest the next day, `2026-01-02`, and run it again: the customers, products and orders that changed have their last version.

On BigQuery or Actian, run the ingestion and this pipeline with `--env <your environment>` instead of `--local`.

When several systems have to be reconciled first, see [`sakila_data_vault`](../../sakila_company/data_transformation/sakila_data_vault). [SQL transformations](../../../docs/local.md#sql-transformations) explains every key.
