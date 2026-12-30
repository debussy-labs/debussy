-- The customer of each payment.
SELECT payment_id, customer_id, load_date, record_source
FROM (
  SELECT
    payment_id, customer_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY payment_id, customer_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      payment_id, customer_id,
      _ts_ingestion AS load_date,
      'mssql_sakila_payment' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mssql_sakila_payment
  ) sources
) keys_seen
WHERE seen = 1
