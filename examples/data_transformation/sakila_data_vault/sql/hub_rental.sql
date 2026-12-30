-- The rentals, all from MySQL.
SELECT rental_id, load_date, record_source
FROM (
  SELECT
    rental_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (PARTITION BY rental_id ORDER BY load_date, record_source) AS seen
  FROM (
    SELECT rental_id, _ts_ingestion AS load_date, 'mysql_sakila_rental' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_rental
  ) sources
) keys_seen
WHERE seen = 1
