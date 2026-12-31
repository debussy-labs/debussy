-- One row for each month and segment of customers. A customer that the shop did not
-- describe yet has no segment.
SELECT
  sales_year,
  sales_month,
  segment,
  COUNT(DISTINCT order_id) AS orders,
  SUM(quantity) AS items,
  SUM(amount) AS amount
FROM (
  SELECT
    EXTRACT(YEAR FROM s.order_date) AS sales_year,
    EXTRACT(MONTH FROM s.order_date) AS sales_month,
    COALESCE(c.segment, 'unknown') AS segment,
    s.order_id,
    s.quantity,
    s.amount
  FROM ${DEBUSSY__REFINED_DATASET}.retail_fact_sales s
  JOIN ${DEBUSSY__REFINED_DATASET}.retail_dim_customer c ON c.customer_id = s.customer_id
) sales
GROUP BY sales_year, sales_month, segment
