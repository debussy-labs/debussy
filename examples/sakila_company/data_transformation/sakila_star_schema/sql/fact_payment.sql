-- One row per payment: the revenue. The payment is from the billing, and its film and store
-- from the rental that the stores know. A payment for no rental has neither.
SELECT
  p.payment_id,
  p.customer_id,
  pr.rental_id,
  i.film_id,
  i.store_id,
  CAST(s.payment_date AS DATE) AS payment_day,
  s.amount
FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_link_payment p
JOIN (
  SELECT payment_id, amount, payment_date
  FROM (
    SELECT
      payment_id, amount, payment_date,
      ROW_NUMBER() OVER (
        PARTITION BY payment_id ORDER BY version_number DESC
      ) AS from_last
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_payment
  ) versions
  WHERE from_last = 1
) s ON s.payment_id = p.payment_id
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.sakila_link_payment_rental pr
  ON pr.payment_id = p.payment_id AND pr.is_current = TRUE
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.sakila_link_rental r
  ON r.rental_id = pr.rental_id AND r.is_current = TRUE
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.sakila_link_inventory i
  ON i.inventory_id = r.inventory_id AND i.is_current = TRUE
WHERE p.is_current = TRUE
