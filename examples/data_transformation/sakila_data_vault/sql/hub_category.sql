-- The categories that PostgreSQL or MySQL know.
SELECT category_id, load_date, record_source
FROM (
  SELECT
    category_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY category_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      category_id,
      _ts_ingestion AS load_date,
      'postgresql_sakila_category' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.postgresql_sakila_category
    UNION ALL
    SELECT
      category_id,
      _ts_ingestion AS load_date,
      'mysql_sakila_film_category' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_film_category
  ) sources
) keys_seen
WHERE seen = 1
