-- The films as they are now, with their category. A film that a store has and the catalog
-- does not is here too, with no title.
SELECT
  h.film_id,
  f.title,
  f.rating,
  f.rental_rate,
  c.name AS category
FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_hub_film h
LEFT JOIN (
  SELECT film_id, title, rating, rental_rate
  FROM (
    SELECT
      film_id, title, rating, rental_rate,
      ROW_NUMBER() OVER (
        PARTITION BY film_id ORDER BY load_date DESC, source_updated_at DESC
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_film
  ) versions
  WHERE version_number = 1
) f ON f.film_id = h.film_id
LEFT JOIN (
  SELECT film_id, category_id
  FROM (
    SELECT
      film_id, category_id,
      ROW_NUMBER() OVER (
        PARTITION BY film_id ORDER BY load_date DESC, category_id
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_link_film_category
  ) versions
  WHERE version_number = 1
) l ON l.film_id = h.film_id
LEFT JOIN (
  SELECT category_id, name
  FROM (
    SELECT
      category_id, name,
      ROW_NUMBER() OVER (
        PARTITION BY category_id ORDER BY load_date DESC, source_updated_at DESC
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_category
  ) versions
  WHERE version_number = 1
) c ON c.category_id = l.category_id
