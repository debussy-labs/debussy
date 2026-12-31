# Transformations

A `sql_transformation` pipeline turns the raw tables of an ingestion into tables that answer a question: first the last version of each row, then the joins and the metrics. It runs SQL on the warehouse, with nothing else to install. It needs a Debussy whose `debussy new pipeline --help` lists `sql_transformation`.

If the project already uses dbt, or the user needs data tests or incremental models, use a `dbt_transformation` instead. See "A project that exists" in the skill.

## 1. The interview

Read the table definitions of the ingestion (`pipelines/<id>/table_schemas/`) and a few rows of each raw table first, so that you propose instead of asking. Then ask one thing: **which questions should the data answer, and who asks them?** Answer with the whole design in one message, for the user to correct:

- **The cleaned tables**, in the trusted dataset: one per raw table that is needed, with its key.
- **The final tables**, in the refined dataset. For each: its name, what one row is ("one row per day and segment"), its columns, and the tables it reads.
- **The definition of each metric, in words.** This is where the numbers go wrong, so do not decide alone: which status counts as a sale, whether a price includes tax or a discount, which date an order belongs to, what happens to rows deleted at the source, and what a missing value means.

Start with one to three final tables. A dimensional model (facts and dimensions) is worth its cost when many questions share the same tables; propose it then, as in the [guide](https://github.com/debussy-labs/debussy/blob/main/docs/local.md#sql-transformations).

## 2. The cleaned tables

A raw table keeps every version of a row that the loads brought. The command writes the `SELECT` that keeps the last one, by the key of the table:

```bash
debussy new pipeline shop_analytics --type sql_transformation --from-pipeline shop_orders --movement customers --key customer_id --movement products --key product_id --movement orders --key order_id --movement order_items --key order_item_id --schedule "0 6 * * *" --start-date 2026-01-01 --no-input
```

- `--from-pipeline` is the ingestion's id. It writes one table for each of its raw tables: remove from the YAML the ones that the design does not need, with their SQL files.
- **Give the `--key` of every table**, `A,B` when it has more than one column. If you do not know it, ask, or check that it is unique in the source. Without one, the `SELECT` gets a `TODO` and returns every version: never leave it so.
- **The schedule has to be after the ingestion ends**: the two pipelines do not wait for each other.

Read each file in `sql/`. Remove the columns that nobody needs and convert the types that came as text. A cleaned table keeps the rows that the source marks as deleted, so filter them here or in the final tables, as agreed.

## 3. The final tables

Write one file for each in the pipeline's `sql/` folder. Read the cleaned tables, never the raw ones. For "how much do we sell, per day and segment?" and "who are our best customers?":

`pipelines/shop_analytics/sql/daily_sales.sql`:

```sql
-- One row per day and customer segment. A sale is an order that was not cancelled.
SELECT
  CAST(o.created_at AS DATE) AS order_date,
  c.segment,
  COUNT(DISTINCT o.order_id) AS orders,
  SUM(i.quantity * p.price) AS revenue
FROM ${DEBUSSY__TRUSTED_DATASET}.orders o
JOIN ${DEBUSSY__TRUSTED_DATASET}.order_items i ON i.order_id = o.order_id
JOIN ${DEBUSSY__TRUSTED_DATASET}.products p ON p.product_id = i.product_id
JOIN ${DEBUSSY__TRUSTED_DATASET}.customers c ON c.customer_id = o.customer_id
WHERE o.status <> 'cancelled'
GROUP BY CAST(o.created_at AS DATE), c.segment
```

`pipelines/shop_analytics/sql/customer_summary.sql`:

```sql
-- One row per customer with an open account, also the ones who never bought.
SELECT
  c.customer_id,
  c.name,
  c.segment,
  COUNT(DISTINCT o.order_id) AS orders,
  COALESCE(SUM(i.quantity * p.price), 0) AS revenue,
  MAX(o.created_at) AS last_order_at
FROM ${DEBUSSY__TRUSTED_DATASET}.customers c
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.orders o
  ON o.customer_id = c.customer_id AND o.status <> 'cancelled'
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.order_items i ON i.order_id = o.order_id
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.products p ON p.product_id = i.product_id
WHERE c.deleted_at IS NULL
GROUP BY c.customer_id, c.name, c.segment
```

Then add a movement for each at the end of `composition.yaml`:

```yaml
  - name: daily_sales
    query_file: sql/daily_sales.sql
    destination_table: ${DEBUSSY__REFINED_DATASET}.daily_sales
  - name: customer_summary
    query_file: sql/customer_summary.sql
    destination_table: ${DEBUSSY__REFINED_DATASET}.customer_summary
```

- Write the definition of the metric in a comment at the top of the file.
- **A join must not repeat rows**: join on the whole key of the table on the "one" side. Adding up an order's own amount after joining its items counts it once per item.
- The SQL is in the warehouse's dialect, and Debussy does not translate it.
- The order comes from the SQL: a movement runs after the ones whose tables it names. Name a table with its dataset, as above. Add `depends_on` only for what the SQL does not show, such as a view.
- Each run replaces the whole table. For a large one, `partitioning` replaces only the run's date: read the [guide](https://github.com/debussy-labs/debussy/blob/main/docs/local.md#sql-transformations) before you use it.

## 4. Check and run

```bash
debussy validate pipelines/shop_analytics/composition.yaml --json
debussy plan pipelines/shop_analytics/composition.yaml --format tree
debussy run pipelines/shop_analytics/composition.yaml --logical-date 2026-01-02 --local --quiet
```

`validate` does not run the SQL: an error in it shows in the run. The raw tables have to be there, so run the ingestion first, with `--local` in both or in neither. One run is enough after several days of ingestion, since it reads them all.

## 5. Prove the numbers

A run that succeeds may still have wrong numbers. Before you show a result, compare:

- **Each cleaned table with the source**: the same number of rows, and one per key.
- **Each total with the cleaned tables**, calculated another way, such as the revenue without the join to the customers.

```bash
python -c "import duckdb; duckdb.connect('.debussy/local/data/warehouse.duckdb', read_only=True).sql('SELECT (SELECT sum(revenue) FROM debussy_refined.daily_sales) AS final, (SELECT sum(i.quantity * p.price) FROM debussy_trusted.order_items i JOIN debussy_trusted.products p USING (product_id) JOIN debussy_trusted.orders o USING (order_id) WHERE o.status <> \'cancelled\') AS expected').show()"
```

If they differ, find the reason before you go on: usually an inner join that dropped rows, or a join that repeated them. Then show the user the answer to their question, a few rows, and the definitions you used.

To send a final table to another database or a bucket, read [reverse-etl.md](reverse-etl.md), with `--table debussy_refined.customer_summary`.
