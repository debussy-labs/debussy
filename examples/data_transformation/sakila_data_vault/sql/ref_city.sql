-- A reference table: the cities as they are now, with their country. It has no history and
-- no hub, since nothing but an address refers to it.
SELECT
  c.city_id,
  c.city,
  n.country
FROM (
  SELECT city_id, city, country_id
  FROM (
    SELECT
      city_id, city, country_id,
      ROW_NUMBER() OVER (
        PARTITION BY city_id ORDER BY _ts_ingestion DESC, _ts_window_start DESC
      ) AS version_number
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_city
  ) versions
  WHERE version_number = 1
) c
LEFT JOIN (
  SELECT country_id, country
  FROM (
    SELECT
      country_id, country,
      ROW_NUMBER() OVER (
        PARTITION BY country_id ORDER BY _ts_ingestion DESC, _ts_window_start DESC
      ) AS version_number
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_country
  ) versions
  WHERE version_number = 1
) n ON n.country_id = c.country_id
