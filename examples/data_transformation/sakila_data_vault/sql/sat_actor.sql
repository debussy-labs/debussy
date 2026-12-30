-- Every version of an actor. A version that was loaded twice has the
-- same _hash_key.
SELECT
  actor_id,
  load_date,
  first_name,
  last_name,
  source_updated_at,
  'postgresql_sakila_actor' AS record_source
FROM (
  SELECT
    actor_id,
    _ts_ingestion AS load_date,
    first_name,
    last_name,
    last_update AS source_updated_at,
    ROW_NUMBER() OVER (
      PARTITION BY actor_id, _hash_key ORDER BY _ts_ingestion
    ) AS seen
  FROM ${DEBUSSY__RAW_DATASET}.postgresql_sakila_actor
) versions
WHERE seen = 1
