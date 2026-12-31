# Reverse ETL

A reverse ETL sends the result of a warehouse query to a database (`reverse_etl_warehouse_to_rdbms`) or to a storage (`reverse_etl_warehouse_to_storage`). It writes outside the local home, so ask before every run and name the destination.

Ask for:

- **What to send**: a table, or a query in the SQL of the environment's warehouse. Offer to write the query, and run it on the warehouse to show the user some rows first. Ask before a query on a warehouse that bills by query, such as BigQuery.
- **Which rows**: a raw table keeps every version of a row that an incremental ingestion loaded. Send a table of a transformation ([transformations.md](transformations.md)), or keep the last version in the query: `SELECT * FROM debussy_raw.mysql_shop_customers QUALIFY row_number() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, _ts_window_start DESC) = 1` (DuckDB and BigQuery).
- **Where**: the type of the destination, its connection id ([connections.md](connections.md)) and the table or the folder.

## To a database

`--destination-type` is `mysql`, `postgresql`, `mssql` or `sqlite`, and `--destination` is `<schema>.<table>`:

```bash
debussy new pipeline crm_customers --type reverse_etl_warehouse_to_rdbms --destination-type mysql --connection crm --movement customers --table debussy_raw.mysql_shop_customers --destination crm.customers --start-date 2026-01-01 --no-input
```

- **The destination table needs a primary key.** With one, a rerun updates the rows. Without one, a rerun inserts them again, and Debussy creates a missing table without a key. So propose the `CREATE TABLE`, with the key, for the user to run first.
- **The destination gets every column of `extraction_query_from_temp`**, with `execution_date` and `load_ts`, which Debussy adds. A table that exists must have them. If the user does not want them, replace the first `SELECT *` of that query with the list of the columns.
- With SQLite, `crm.totals` is the table `totals` of the file `crm.db`, next to the connection's file.

## To a storage

`--destination-type` is `gcs`, `s3`, `adls`, `sftp` or `local`; `azure_blob` runs on Airflow only. `--format` is `CSV` (the default) or `PARQUET`:

```bash
debussy new pipeline partner_orders --type reverse_etl_warehouse_to_storage --destination-type sftp --connection partner_sftp --movement orders --query-file orders.sql --destination /incoming/orders --format CSV --delimiter ";" --start-date 2026-01-01 --no-input
```

An SFTP server's connection has `host`, `port`, `user` and `password` (or `key_file`), and needs the extra `sftp`. `local` takes a path and no connection.

## More than one movement

Repeat `--movement`. The options after one are its own, and the ones before the first are of all:

```bash
debussy new pipeline crm --type reverse_etl_warehouse_to_rdbms --destination-type mysql --connection crm --movement customers --table debussy_raw.mysql_shop_customers --destination crm.customers --movement orders --query-file orders.sql --destination crm.orders --no-input
```

## Check and run

`debussy schema check` is for ingestions only. Use `validate` and `plan`, show the user the query, the destination and the number of rows, and run after a yes:

```bash
debussy validate pipelines/crm_customers/composition.yaml --json
debussy run pipelines/crm_customers/composition.yaml --logical-date 2026-01-01 --local --quiet
```

`--local` reads the local warehouse, and still writes to the real destination. Leave it out to read the environment's own warehouse.

The log has a warning, `truncate without a partition deletes every row of ...debussy_temp...`: it is the pipeline's own temporary table, and is expected. Then count the rows at the destination, or list the file.
