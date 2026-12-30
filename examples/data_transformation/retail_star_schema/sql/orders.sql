-- The raw table keeps every version of a row that the loads brought: keep the last one.
SELECT
  order_id,
  customer_id,
  status,
  created_at,
  updated_at
FROM (
  SELECT
    order_id,
    customer_id,
    status,
    created_at,
    updated_at,
    ROW_NUMBER() OVER (
      PARTITION BY order_id
      ORDER BY _ts_ingestion DESC, _ts_window_start DESC
    ) AS version_number
  FROM ${DEBUSSY__RAW_DATASET}.sqlite_retail_orders
) versions
WHERE version_number = 1
