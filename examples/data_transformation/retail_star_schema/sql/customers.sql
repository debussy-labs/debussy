-- The raw table keeps every version of a row that the loads brought: keep the last one.
SELECT
  customer_id,
  name,
  email,
  segment,
  created_at,
  updated_at,
  deleted_at
FROM (
  SELECT
    customer_id,
    name,
    email,
    segment,
    created_at,
    updated_at,
    deleted_at,
    ROW_NUMBER() OVER (
      PARTITION BY customer_id
      ORDER BY _ts_ingestion DESC, _ts_window_start DESC
    ) AS version_number
  FROM ${DEBUSSY__RAW_DATASET}.sqlite_retail_customers
) versions
WHERE version_number = 1
