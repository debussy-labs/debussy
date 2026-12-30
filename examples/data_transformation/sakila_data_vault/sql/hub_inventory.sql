-- The copies of the films that SQL Server or MySQL know.
SELECT inventory_id, load_date, record_source
FROM (
  SELECT
    inventory_id,
    load_date,
    record_source,
    ROW_NUMBER() OVER (
      PARTITION BY inventory_id ORDER BY load_date, record_source
    ) AS seen
  FROM (
    SELECT
      inventory_id,
      _ts_ingestion AS load_date,
      'mssql_sakila_inventory' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mssql_sakila_inventory
    UNION ALL
    SELECT
      inventory_id,
      _ts_ingestion AS load_date,
      'mysql_sakila_rental' AS record_source
    FROM ${DEBUSSY__RAW_DATASET}.mysql_sakila_rental
  ) sources
) keys_seen
WHERE seen = 1
