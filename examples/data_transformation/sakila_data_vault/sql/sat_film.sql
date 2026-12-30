-- Every version of a film. A version that was loaded twice has the
-- same _hash_key.
SELECT
  film_id,
  load_date,
  title,
  rating,
  rental_rate,
  source_updated_at,
  'postgresql_sakila_film' AS record_source
FROM (
  SELECT
    film_id,
    _ts_ingestion AS load_date,
    title,
    rating,
    rental_rate,
    last_update AS source_updated_at,
    ROW_NUMBER() OVER (
      PARTITION BY film_id, _hash_key ORDER BY _ts_ingestion
    ) AS seen
  FROM ${DEBUSSY__RAW_DATASET}.postgresql_sakila_film
) versions
WHERE seen = 1
