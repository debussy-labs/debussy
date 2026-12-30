-- The address of each customer: the CRM has the customer, and the stores the address.
SELECT customer_id, address_id, load_date, record_source
FROM (
  SELECT
    customer_id, address_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY customer_id, address_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      customer_id, address_id,
      _ts_ingestion AS load_date,
      'mssql_sakila_customer' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mssql_sakila_customer
  ) sources
) keys_seen
WHERE seen = 1
