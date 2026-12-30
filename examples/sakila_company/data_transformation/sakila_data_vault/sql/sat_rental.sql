-- Every version of a rental. A version that was loaded twice has the
-- same _hash_key.
SELECT
  rental_id,
  load_date,
  rental_date,
  return_date,
  source_updated_at,
  'mysql_sakila_rental' AS record_source
FROM (
  SELECT
    rental_id,
    _ts_ingestion AS load_date,
    rental_date,
    return_date,
    last_update AS source_updated_at,
    ROW_NUMBER() OVER (
      PARTITION BY rental_id, _hash_key ORDER BY _ts_ingestion
    ) AS seen
  FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_rental
) versions
WHERE seen = 1
