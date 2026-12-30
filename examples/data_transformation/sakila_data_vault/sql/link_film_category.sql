-- The category of each film.
SELECT film_id, category_id, load_date, record_source
FROM (
  SELECT
    film_id, category_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY film_id, category_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      film_id, category_id,
      _ts_ingestion AS load_date,
      'postgresql_sakila_film_category' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.postgresql_sakila_film_category
  ) sources
) keys_seen
WHERE seen = 1
