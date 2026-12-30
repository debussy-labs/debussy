-- One row per item of an order. The shop keeps no price in the item, so the amount is at
-- the current price of the product. A cancelled order is not a sale.
SELECT
  i.order_item_id,
  o.order_id,
  c.customer_id,
  p.product_id,
  CAST(o.created_at AS DATE) AS order_date,
  i.quantity,
  i.quantity * p.current_price AS amount
FROM ${DEBUSSY__TRUSTED_DATASET}.retail_order_items i
JOIN ${DEBUSSY__TRUSTED_DATASET}.retail_orders o ON o.order_id = i.order_id
JOIN ${DEBUSSY__REFINED_DATASET}.retail_dim_customer c ON c.customer_id = o.customer_id
JOIN ${DEBUSSY__REFINED_DATASET}.retail_dim_product p ON p.product_id = i.product_id
WHERE o.status <> 'cancelled'
