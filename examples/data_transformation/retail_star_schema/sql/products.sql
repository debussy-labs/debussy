-- The raw table keeps every version of a row that the loads brought: keep the last one.
SELECT
  product_id,
  name,
  price,
  created_at,
  updated_at
FROM (
  SELECT
    product_id,
    name,
    price,
    created_at,
    updated_at,
    ROW_NUMBER() OVER (
      PARTITION BY product_id
      ORDER BY _ts_ingestion DESC, _ts_window_start DESC
    ) AS version_number
  FROM ${DEBUSSY__RAW_DATASET}.sqlite_retail_products
) versions
WHERE version_number = 1
