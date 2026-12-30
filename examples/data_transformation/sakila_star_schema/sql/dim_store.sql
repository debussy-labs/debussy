-- The stores, with their address.
SELECT
  h.store_id,
  a.address,
  a.district,
  c.city,
  c.country
FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_hub_store h
LEFT JOIN (
  SELECT store_id, address_id
  FROM (
    SELECT
      store_id, address_id,
      ROW_NUMBER() OVER (
        PARTITION BY store_id ORDER BY load_date DESC, address_id
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_link_store_address
  ) versions
  WHERE version_number = 1
) l ON l.store_id = h.store_id
LEFT JOIN (
  SELECT address_id, address, district, city_id
  FROM (
    SELECT
      address_id, address, district, city_id,
      ROW_NUMBER() OVER (
        PARTITION BY address_id ORDER BY load_date DESC, source_updated_at DESC
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_address
  ) versions
  WHERE version_number = 1
) a ON a.address_id = l.address_id
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.sakila_ref_city c ON c.city_id = a.city_id
