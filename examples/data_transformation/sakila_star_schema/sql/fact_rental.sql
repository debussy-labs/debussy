-- One row per rental: MySQL has the rental, and SQL Server the film and the store of the
-- copy.
SELECT
  r.rental_id,
  i.film_id,
  i.store_id,
  CAST(s.rental_date AS DATE) AS rental_day,
  CAST(s.return_date AS DATE) AS return_day,
  CASE WHEN s.return_date IS NULL THEN 0 ELSE 1 END AS is_returned
FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_link_rental r
JOIN (
  SELECT inventory_id, film_id, store_id
  FROM (
    SELECT
      inventory_id, film_id, store_id,
      ROW_NUMBER() OVER (
        PARTITION BY inventory_id ORDER BY load_date DESC, film_id, store_id
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_link_inventory
  ) versions
  WHERE version_number = 1
) i ON i.inventory_id = r.inventory_id
JOIN (
  SELECT rental_id, rental_date, return_date
  FROM (
    SELECT
      rental_id, rental_date, return_date,
      ROW_NUMBER() OVER (
        PARTITION BY rental_id ORDER BY load_date DESC, source_updated_at DESC
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_rental
  ) versions
  WHERE version_number = 1
) s ON s.rental_id = r.rental_id
