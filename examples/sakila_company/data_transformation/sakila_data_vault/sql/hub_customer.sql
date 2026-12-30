-- The customers that the CRM or the stores know, with what refers to them.
SELECT customer_id, load_date, record_source
FROM (
  SELECT
    customer_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY customer_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      customer_id,
      _ts_ingestion AS load_date,
      'mssql_sakila_customer' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mssql_sakila_customer
    UNION ALL
    SELECT
      customer_id,
      _ts_ingestion AS load_date,
      'mssql_sakila_payment' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mssql_sakila_payment
    UNION ALL
    SELECT
      customer_id,
      _ts_ingestion AS load_date,
      'mysql_sakila_customer' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_customer
    UNION ALL
    SELECT
      customer_id,
      _ts_ingestion AS load_date,
      'mysql_sakila_rental' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_rental
  ) sources
) keys_seen
WHERE seen = 1
