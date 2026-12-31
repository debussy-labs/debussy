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
        PARTITION BY film_id ORDER BY version_number DESC
      ) AS from_last
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_film
  ) versions
  WHERE from_last = 1
) f ON f.film_id = h.film_id
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.sakila_link_film_category l
  ON l.film_id = h.film_id AND l.is_current = TRUE
LEFT JOIN (
  SELECT category_id, name
  FROM (
    SELECT
      category_id, name,
      ROW_NUMBER() OVER (
        PARTITION BY category_id ORDER BY version_number DESC
      ) AS from_last
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_category
  ) versions
  WHERE from_last = 1
) c ON c.category_id = l.category_id
