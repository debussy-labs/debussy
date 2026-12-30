-- The addresses of the stores and of the customers.
SELECT address_id, load_date, record_source
FROM (
  SELECT
    address_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY address_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      address_id,
      _ts_ingestion AS load_date,
      'mysql_sakila_address' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_address
    UNION ALL
    SELECT
      address_id,
      _ts_ingestion AS load_date,
      'mysql_sakila_store' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_store
    UNION ALL
    SELECT
      address_id,
      _ts_ingestion AS load_date,
      'mssql_sakila_customer' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mssql_sakila_customer
  ) sources
) keys_seen
WHERE seen = 1
