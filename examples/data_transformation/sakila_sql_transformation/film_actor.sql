-- The raw table keeps every version of a row that the ingestions loaded: keep the last one.
SELECT actor_id, film_id, last_update
FROM (
  SELECT
    actor_id,
    film_id,
    last_update,
    ROW_NUMBER() OVER (
      PARTITION BY actor_id, film_id
      ORDER BY last_update DESC, _ts_ingestion DESC
    ) AS version_number
  FROM ${DEBUSSY__RAW_DATASET}.sqlite_sakila_film_actor
) versions
WHERE version_number = 1
