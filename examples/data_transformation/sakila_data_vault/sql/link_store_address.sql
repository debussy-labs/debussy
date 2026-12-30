-- The address of each store.
SELECT store_id, address_id, load_date, record_source
FROM (
  SELECT
    store_id, address_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY store_id, address_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      store_id, address_id,
      _ts_ingestion AS load_date,
      'mssql_sakila_store' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mssql_sakila_store
  ) sources
) keys_seen
WHERE seen = 1
