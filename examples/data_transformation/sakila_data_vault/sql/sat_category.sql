-- Every version of a category. A version that was loaded twice has the
-- same _hash_key.
SELECT
  category_id,
  load_date,
  name,
  source_updated_at,
  'postgresql_sakila_category' AS record_source
FROM (
  SELECT
    category_id,
    _ts_ingestion AS load_date,
    name,
    last_update AS source_updated_at,
    ROW_NUMBER() OVER (
      PARTITION BY category_id, _hash_key ORDER BY _ts_ingestion
    ) AS seen
  FROM ${DEBUSSY__RAW_DATASET}.postgresql_sakila_category
) versions
WHERE seen = 1
