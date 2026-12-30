-- The copy that each rental took, and the customer who took it.
SELECT rental_id, inventory_id, customer_id, load_date, record_source
FROM (
  SELECT
    rental_id, inventory_id, customer_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY rental_id, inventory_id, customer_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      rental_id, inventory_id, customer_id,
      _ts_ingestion AS load_date,
      'mysql_sakila_rental' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_rental
  ) sources
) keys_seen
WHERE seen = 1
