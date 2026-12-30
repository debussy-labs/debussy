-- The rental that a payment is for: the billing has the payment, and the stores the
-- rental. A payment may be for none.
SELECT payment_id, rental_id, load_date, record_source
FROM (
  SELECT
    payment_id, rental_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY payment_id, rental_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      payment_id, rental_id,
      _ts_ingestion AS load_date,
      'mssql_sakila_payment' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mssql_sakila_payment
    WHERE rental_id IS NOT NULL
  ) sources
) keys_seen
WHERE seen = 1
