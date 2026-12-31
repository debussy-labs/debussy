-- The segment that sold the most in each month, the first by name in a tie.
SELECT sales_year, sales_month, segment, amount
FROM (
  SELECT
    sales_year,
    sales_month,
    segment,
    amount,
    ROW_NUMBER() OVER (
      PARTITION BY sales_year, sales_month ORDER BY amount DESC, segment
    ) AS place
  FROM ${DEBUSSY__REFINED_DATASET}.retail_monthly_sales
) ranked
WHERE place = 1
