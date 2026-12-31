-- The stores, with their address.
SELECT
  h.store_id,
  a.address,
  a.district,
  c.city,
  n.country
FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_hub_store h
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.sakila_link_store_address l
  ON l.store_id = h.store_id AND l.is_current = TRUE
LEFT JOIN (
  SELECT address_id, address, district, city_id
  FROM (
    SELECT
      address_id, address, district, city_id,
      ROW_NUMBER() OVER (
        PARTITION BY address_id ORDER BY version_number DESC
      ) AS from_last
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_address
  ) versions
  WHERE from_last = 1
) a ON a.address_id = l.address_id
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.sakila_ref_city c ON c.city_id = a.city_id
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.sakila_ref_country n ON n.country_id = c.country_id
