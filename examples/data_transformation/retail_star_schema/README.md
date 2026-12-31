# A star schema from one source, with no SQL

A `dimensional_model` pipeline: [`composition.yaml`](composition.yaml) says which key each raw table of the [`sqlite_retail_ingestion`](../../data_ingestion/sqlite_retail_ingestion) example has, which tables it refers to, and what the reports need. Debussy writes the SQL of three tables in the refined dataset (`DEBUSSY__REFINED_DATASET`):

| Table | One row for each |
| --- | --- |
| `retail_dim_customer` | customer, as it is now |
| `retail_dim_product` | product, with its current price |
| `retail_fact_sales` | item of an order that was not cancelled |

A raw table keeps every version of a row, and the model reads the last one. A sale of a customer that the source does not have yet stays in the fact, and the customer is in the dimension with `is_inferred` true. A run replaces the tables, so running it again gives the same rows.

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

debussy plan examples/data_transformation/retail_star_schema/composition.yaml --format sql
debussy run examples/data_transformation/retail_star_schema/composition.yaml --local

python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('SELECT segment, sum(amount) AS sales FROM debussy_refined.retail_fact_sales JOIN debussy_refined.retail_dim_customer USING (customer_id) GROUP BY ALL ORDER BY sales DESC'))"
```

Generate and ingest the next day, `2026-01-02`, and run it again: the customers, products and orders that changed have their last version.

On BigQuery or Actian, run the ingestion and this pipeline with `--env <your environment>` instead of `--local`.

When several systems have to be reconciled first, see [`sakila_data_vault`](../../sakila_company/data_transformation/sakila_data_vault). For more tables from this one, with SQL of your own, see [`retail_monthly_sales`](../retail_monthly_sales). [Dimensional models](../../../docs/local.md#dimensional-models) explains every key.
