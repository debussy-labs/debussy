-- One row per customer, from two systems that may disagree: the CRM wins, and the stores
-- give what it does not have. emails_differ marks the customers to look at.
SELECT
  h.customer_id,
  COALESCE(crm.first_name, st.first_name) AS first_name,
  COALESCE(crm.last_name, st.last_name) AS last_name,
  COALESCE(crm.email, st.email) AS email,
  COALESCE(crm.active, st.active) AS is_active,
  CASE WHEN crm.email <> st.email THEN 1 ELSE 0 END AS emails_differ,
  c.city,
  c.country
FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_hub_customer h
LEFT JOIN (
  SELECT customer_id, first_name, last_name, email, active
  FROM (
    SELECT
      customer_id, first_name, last_name, email, active,
      ROW_NUMBER() OVER (
        PARTITION BY customer_id ORDER BY load_date DESC, source_updated_at DESC
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_customer_crm
  ) versions
  WHERE version_number = 1
) crm ON crm.customer_id = h.customer_id
LEFT JOIN (
  SELECT customer_id, first_name, last_name, email, active
  FROM (
    SELECT
      customer_id, first_name, last_name, email, active,
      ROW_NUMBER() OVER (
        PARTITION BY customer_id ORDER BY load_date DESC, source_updated_at DESC
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_customer_store
  ) versions
  WHERE version_number = 1
) st ON st.customer_id = h.customer_id
LEFT JOIN (
  SELECT customer_id, address_id
  FROM (
    SELECT
      customer_id, address_id,
      ROW_NUMBER() OVER (
        PARTITION BY customer_id ORDER BY load_date DESC, address_id
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_link_customer_address
  ) versions
  WHERE version_number = 1
) l ON l.customer_id = h.customer_id
LEFT JOIN (
  SELECT address_id, city_id
  FROM (
    SELECT
      address_id, city_id,
      ROW_NUMBER() OVER (
        PARTITION BY address_id ORDER BY load_date DESC, source_updated_at DESC
      ) AS version_number
    FROM ${DEBUSSY__TRUSTED_DATASET}.sakila_sat_address
  ) versions
  WHERE version_number = 1
) a ON a.address_id = l.address_id
LEFT JOIN ${DEBUSSY__TRUSTED_DATASET}.sakila_ref_city c ON c.city_id = a.city_id
