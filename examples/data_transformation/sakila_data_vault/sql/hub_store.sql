-- The stores.
SELECT store_id, load_date, record_source
FROM (
  SELECT
    store_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY store_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      store_id,
      _ts_ingestion AS load_date,
      'mysql_sakila_store' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_store
    UNION ALL
    SELECT
      store_id,
      _ts_ingestion AS load_date,
      'mysql_sakila_inventory' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_inventory
  ) sources
) keys_seen
WHERE seen = 1
