SELECT
  customer_id,
  name AS customer_name,
  segment,
  CAST(created_at AS DATE) AS customer_since,
  CASE WHEN deleted_at IS NULL THEN 1 ELSE 0 END AS is_active
FROM ${DEBUSSY__TRUSTED_DATASET}.retail_customers
