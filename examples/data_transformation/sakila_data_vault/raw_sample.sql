-- A few rows of the raw tables that the MySQL, PostgreSQL and SQL Server ingestions load,
-- to run the example on DuckDB without the three databases. They have only the columns
-- that the vault reads. README.md in this folder runs this file.
CREATE SCHEMA IF NOT EXISTS debussy_raw;

-- MySQL. The price of film 1 changed on the second day, and the rental 1 was returned. The
-- second day loaded film 2 again, as it was.
CREATE OR REPLACE TABLE debussy_raw.mysql_sakila_film (
  film_id BIGINT, title VARCHAR, rating VARCHAR, rental_rate DECIMAL(38, 9),
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mysql_sakila_film VALUES
  (1, 'ACADEMY DINOSAUR', 'PG', 0.99, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', 'f1'),
  (2, 'ACE GOLDFINGER', 'G', 4.99, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', 'f2'),
  (3, 'ADAPTATION HOLES', 'NC-17', 2.99, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', 'f3'),
  (1, 'ACADEMY DINOSAUR', 'PG', 1.99, '2026-01-02 09:00:00+00', '2026-01-03 01:00:00+00', 'f4'),
  (2, 'ACE GOLDFINGER', 'G', 4.99, '2026-01-01 08:00:00+00', '2026-01-03 01:00:00+00', 'f2');

CREATE OR REPLACE TABLE debussy_raw.mysql_sakila_film_category (
  film_id BIGINT, category_id BIGINT,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mysql_sakila_film_category VALUES
  (1, 6, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', 'c1'),
  (2, 11, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', 'c2'),
  (3, 6, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', 'c3');

CREATE OR REPLACE TABLE debussy_raw.mysql_sakila_address (
  address_id BIGINT, address VARCHAR, district VARCHAR,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mysql_sakila_address VALUES
  (1, '47 MySakila Drive', 'Alberta', '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', 'a1'),
  (2, '28 MySQL Boulevard', 'QLD', '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', 'a2');

CREATE OR REPLACE TABLE debussy_raw.mysql_sakila_rental (
  rental_id BIGINT, rental_date TIMESTAMPTZ, inventory_id BIGINT, return_date TIMESTAMPTZ,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mysql_sakila_rental VALUES
  (1, '2026-01-01 10:00:00+00', 10, NULL, '2026-01-01 10:00:00+00', '2026-01-02 01:00:00+00', 'r1'),
  (2, '2026-01-01 15:00:00+00', 20, NULL, '2026-01-01 15:00:00+00', '2026-01-02 01:00:00+00', 'r2'),
  (1, '2026-01-01 10:00:00+00', 10, '2026-01-02 12:00:00+00', '2026-01-02 12:00:00+00', '2026-01-03 01:00:00+00', 'r3'),
  (3, '2026-01-02 16:00:00+00', 11, NULL, '2026-01-02 16:00:00+00', '2026-01-03 01:00:00+00', 'r4');

-- PostgreSQL.
CREATE OR REPLACE TABLE debussy_raw.postgresql_sakila_category (
  category_id BIGINT, name VARCHAR,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.postgresql_sakila_category VALUES
  (6, 'Documentary', '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', 'g1'),
  (11, 'Horror', '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', 'g2');

-- SQL Server. It has a copy of film 4, which MySQL does not know yet.
CREATE OR REPLACE TABLE debussy_raw.mssql_sakila_store (
  store_id BIGINT, address_id BIGINT,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mssql_sakila_store VALUES
  (1, 1, '2026-01-01 08:00:00+00', '2026-01-02 03:00:00+00', 's1'),
  (2, 2, '2026-01-01 08:00:00+00', '2026-01-02 03:00:00+00', 's2');

CREATE OR REPLACE TABLE debussy_raw.mssql_sakila_inventory (
  inventory_id BIGINT, film_id BIGINT, store_id BIGINT,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mssql_sakila_inventory VALUES
  (10, 1, 1, '2026-01-01 08:00:00+00', '2026-01-02 03:00:00+00', 'i1'),
  (11, 2, 1, '2026-01-01 08:00:00+00', '2026-01-02 03:00:00+00', 'i2'),
  (20, 3, 2, '2026-01-01 08:00:00+00', '2026-01-02 03:00:00+00', 'i3'),
  (21, 4, 2, '2026-01-01 08:00:00+00', '2026-01-02 03:00:00+00', 'i4');
