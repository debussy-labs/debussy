# The sales by month, with SQL alone

A `sql_transformation` pipeline: each movement writes one table of the refined dataset, from a `SELECT` of your own. It reads the star schema of [`retail_star_schema`](../retail_star_schema), so run that one first, as its README shows. Then, from the repository root:

```bash
debussy plan examples/data_transformation/retail_monthly_sales/composition.yaml --format tree
debussy run examples/data_transformation/retail_monthly_sales/composition.yaml --local

python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('FROM debussy_refined.retail_best_segment ORDER BY sales_year, sales_month'))"
```

| Table | One row for each |
| --- | --- |
| `retail_monthly_sales` | month and segment of customers, with the orders, the items and the amount |
| `retail_best_segment` | month: the segment that sold the most |

`best_segment` comes first in the YAML and runs last: Debussy finds in its SQL the table that it reads. A run replaces the tables, so running it again gives the same rows.

The SQL runs as it is on DuckDB, BigQuery and Actian: Debussy does not translate it. [SQL transformations](../../../docs/local.md#sql-transformations) explains every key.
