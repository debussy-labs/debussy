-- One row per rental of the stores.
SELECT
  r.rental_id,
  r.customer_id,
  i.film_id,
  i.store_id,
  CAST(s.rental_date AS DATE) AS rental_day,
  CAST(s.return_date AS DATE) AS return_day,
  CASE WHEN s.return_date IS NULL THEN 0 ELSE 1 END AS is_returned
FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_link_rental r
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.sakila_link_inventory i
  ON i.inventory_id = r.inventory_id AND i.is_current = TRUE
JOIN (
  SELECT rental_id, rental_date, return_date
  FROM (
    SELECT
      rental_id, rental_date, return_date,
      ROW_NUMBER() OVER (
        PARTITION BY rental_id ORDER BY version_number DESC
      ) AS from_last
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_rental
  ) versions
  WHERE from_last = 1
) s ON s.rental_id = r.rental_id
WHERE r.is_current = TRUE
