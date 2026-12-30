-- Every version of an address. A version that was loaded twice has the
-- same _hash_key.
SELECT
  address_id,
  load_date,
  address,
  district,
  city_id,
  source_updated_at,
  'mysql_sakila_address' AS record_source
FROM (
  SELECT
    address_id,
    _ts_ingestion AS load_date,
    address,
    district,
    city_id,
    last_update AS source_updated_at,
    ROW_NUMBER() OVER (
      PARTITION BY address_id, _hash_key ORDER BY _ts_ingestion
    ) AS seen
  FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_address
) versions
WHERE seen = 1
