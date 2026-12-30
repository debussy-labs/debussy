-- The films that MySQL or SQL Server know.
SELECT film_id, load_date, record_source
FROM (
  SELECT
    film_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (PARTITION BY film_id ORDER BY load_date, record_source) AS seen
  FROM (
    SELECT film_id, _ts_ingestion AS load_date, 'mysql_sakila_film' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_film
    UNION ALL
    SELECT
      film_id,
      _ts_ingestion AS load_date,
      'mysql_sakila_film_category' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_film_category
    UNION ALL
    SELECT
      film_id,
      _ts_ingestion AS load_date,
      'mssql_sakila_inventory' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mssql_sakila_inventory
  ) sources
) keys_seen
WHERE seen = 1
