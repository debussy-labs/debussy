-- Every version of what the stores say about a customer. A version that was loaded twice has the
-- same _hash_key.
SELECT
  customer_id,
  load_date,
  first_name,
  last_name,
  email,
  active,
  source_updated_at,
  'mysql_sakila_customer' AS record_source
FROM (
  SELECT
    customer_id,
    _ts_ingestion AS load_date,
    first_name,
    last_name,
    email,
    active,
    last_update AS source_updated_at,
    ROW_NUMBER() OVER (
      PARTITION BY customer_id, _hash_key ORDER BY _ts_ingestion
    ) AS seen
  FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_customer
) versions
WHERE seen = 1
