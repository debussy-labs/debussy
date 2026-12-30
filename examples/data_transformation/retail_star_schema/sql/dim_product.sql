SELECT
  product_id,
  name AS product_name,
  price AS current_price
FROM ${DEBUSSY__TRUSTED_DATASET}.retail_products
