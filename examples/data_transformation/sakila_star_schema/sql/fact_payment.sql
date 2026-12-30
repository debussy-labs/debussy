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
FROM (
  SELECT payment_id, customer_id
  FROM (
    SELECT
      payment_id, customer_id,
      ROW_NUMBER() OVER (
        PARTITION BY payment_id ORDER BY load_date DESC, customer_id
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_link_payment
  ) versions
  WHERE version_number = 1
) p
JOIN (
  SELECT payment_id, amount, payment_date
  FROM (
    SELECT
      payment_id, amount, payment_date,
      ROW_NUMBER() OVER (
        PARTITION BY payment_id ORDER BY load_date DESC, source_updated_at DESC
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_payment
  ) versions
  WHERE version_number = 1
) s ON s.payment_id = p.payment_id
LEFT JOIN (
  SELECT payment_id, rental_id
  FROM (
    SELECT
      payment_id, rental_id,
      ROW_NUMBER() OVER (
        PARTITION BY payment_id ORDER BY load_date DESC, rental_id
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_link_payment_rental
  ) versions
  WHERE version_number = 1
) pr ON pr.payment_id = p.payment_id
LEFT JOIN (
  SELECT rental_id, inventory_id
  FROM (
    SELECT
      rental_id, inventory_id,
      ROW_NUMBER() OVER (
        PARTITION BY rental_id ORDER BY load_date DESC, inventory_id
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_link_rental
  ) versions
  WHERE version_number = 1
) r ON r.rental_id = pr.rental_id
LEFT JOIN (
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
