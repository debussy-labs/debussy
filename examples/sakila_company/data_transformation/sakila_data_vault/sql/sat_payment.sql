-- Every version of a payment. A version that was loaded twice has the
-- same _hash_key.
SELECT
  payment_id,
  load_date,
  amount,
  payment_date,
  source_updated_at,
  'mssql_sakila_payment' AS record_source
FROM (
  SELECT
    payment_id,
    _ts_ingestion AS load_date,
    amount,
    payment_date,
    last_update AS source_updated_at,
    ROW_NUMBER() OVER (
      PARTITION BY payment_id, _hash_key ORDER BY _ts_ingestion
    ) AS seen
  FROM ${DEBUSSY__RAW_DATASET}.mssql_sakila_payment
) versions
WHERE seen = 1
