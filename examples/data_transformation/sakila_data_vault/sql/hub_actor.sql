-- The actors of the catalog.
SELECT actor_id, load_date, record_source
FROM (
  SELECT
    actor_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY actor_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      actor_id,
      _ts_ingestion AS load_date,
      'postgresql_sakila_actor' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.postgresql_sakila_actor
    UNION ALL
    SELECT
      actor_id,
      _ts_ingestion AS load_date,
      'postgresql_sakila_film_actor' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.postgresql_sakila_film_actor
  ) sources
) keys_seen
WHERE seen = 1
