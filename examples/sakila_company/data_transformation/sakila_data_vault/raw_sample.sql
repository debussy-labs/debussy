-- A few rows of the raw tables that the MySQL, PostgreSQL and SQL Server ingestions load,
-- to run the example on DuckDB without the three databases. They have only the columns
-- that the vault reads. README.md in this folder runs this file.
CREATE SCHEMA IF NOT EXISTS debussy_raw;

-- The stores, in MySQL. On the second day rental 1 was returned, and rental 3 is new.
CREATE OR REPLACE TABLE debussy_raw.mysql_sakila_store (
  store_id BIGINT, address_id BIGINT,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mysql_sakila_store VALUES
  (1, 1, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 's1'),
  (2, 2, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 's2');

-- Film 4 is not in the catalog yet.
CREATE OR REPLACE TABLE debussy_raw.mysql_sakila_inventory (
  inventory_id BIGINT, film_id BIGINT, store_id BIGINT,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mysql_sakila_inventory VALUES
  (10, 1, 1, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'i1'),
  (11, 2, 1, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'i2'),
  (20, 3, 2, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'i3'),
  (21, 4, 2, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'i4');

CREATE OR REPLACE TABLE debussy_raw.mysql_sakila_address (
  address_id BIGINT, address VARCHAR, district VARCHAR, city_id BIGINT,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mysql_sakila_address VALUES
  (1, '47 MySakila Drive', 'Alberta', 300, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'a1'),
  (2, '28 MySQL Boulevard', 'QLD', 576, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'a2'),
  (5, '1913 Hanoi Way', 'Nagasaki', 463, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'a5'),
  (6, '1121 Loja Avenue', 'California', 449, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'a6');

CREATE OR REPLACE TABLE debussy_raw.mysql_sakila_city (
  city_id BIGINT, city VARCHAR, country_id BIGINT,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mysql_sakila_city VALUES
  (300, 'Lethbridge', 20, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 't1'),
  (449, 'San Bernardino', 103, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 't2'),
  (463, 'Sasebo', 50, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 't3'),
  (576, 'Woodridge', 8, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 't4');

CREATE OR REPLACE TABLE debussy_raw.mysql_sakila_country (
  country_id BIGINT, country VARCHAR,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mysql_sakila_country VALUES
  (8, 'Australia', '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'n1'),
  (20, 'Canada', '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'n2'),
  (50, 'Japan', '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'n3'),
  (103, 'United States', '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'n4');

-- The CRM has another email for customer 1, and does not know customer 3 yet.
CREATE OR REPLACE TABLE debussy_raw.mysql_sakila_customer (
  customer_id BIGINT, first_name VARCHAR, last_name VARCHAR, email VARCHAR, active BOOLEAN,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mysql_sakila_customer VALUES
  (1, 'MARY', 'SMITH', 'mary@example.com', TRUE, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'u1'),
  (2, 'PATRICIA', 'JOHNSON', 'patricia@example.com', TRUE, '2026-01-01 08:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'u2'),
  (3, 'LINDA', 'WILLIAMS', 'linda@example.com', TRUE, '2026-01-02 16:00:00+00', '2026-01-03 01:00:00+00', '2026-01-02 00:00:00+00', 'u3');

CREATE OR REPLACE TABLE debussy_raw.mysql_sakila_rental (
  rental_id BIGINT, rental_date TIMESTAMPTZ, inventory_id BIGINT, customer_id BIGINT, return_date TIMESTAMPTZ,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mysql_sakila_rental VALUES
  (1, '2026-01-01 10:00:00+00', 10, 1, NULL, '2026-01-01 10:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'r1'),
  (2, '2026-01-01 15:00:00+00', 20, 2, NULL, '2026-01-01 15:00:00+00', '2026-01-02 01:00:00+00', '2026-01-01 00:00:00+00', 'r2'),
  (1, '2026-01-01 10:00:00+00', 10, 1, '2026-01-02 12:00:00+00', '2026-01-02 12:00:00+00', '2026-01-03 01:00:00+00', '2026-01-02 00:00:00+00', 'r3'),
  (3, '2026-01-02 16:00:00+00', 11, 3, NULL, '2026-01-02 16:00:00+00', '2026-01-03 01:00:00+00', '2026-01-02 00:00:00+00', 'r4');

-- The film catalog, in PostgreSQL. The price of film 1 changed on the second day, which
-- loaded film 2 again, as it was.
CREATE OR REPLACE TABLE debussy_raw.postgresql_sakila_film (
  film_id BIGINT, title VARCHAR, rating VARCHAR, rental_rate DECIMAL(38, 9),
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.postgresql_sakila_film VALUES
  (1, 'ACADEMY DINOSAUR', 'PG', 0.99, '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'f1'),
  (2, 'ACE GOLDFINGER', 'G', 4.99, '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'f2'),
  (3, 'ADAPTATION HOLES', 'NC-17', 2.99, '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'f3'),
  (1, 'ACADEMY DINOSAUR', 'PG', 1.99, '2026-01-02 09:00:00+00', '2026-01-03 02:00:00+00', '2026-01-02 00:00:00+00', 'f4'),
  (2, 'ACE GOLDFINGER', 'G', 4.99, '2026-01-01 08:00:00+00', '2026-01-03 02:00:00+00', '2026-01-02 00:00:00+00', 'f2');

CREATE OR REPLACE TABLE debussy_raw.postgresql_sakila_actor (
  actor_id BIGINT, first_name VARCHAR, last_name VARCHAR,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.postgresql_sakila_actor VALUES
  (1, 'PENELOPE', 'GUINESS', '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'p1'),
  (19, 'BOB', 'FAWCETT', '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'p2');

CREATE OR REPLACE TABLE debussy_raw.postgresql_sakila_category (
  category_id BIGINT, name VARCHAR,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.postgresql_sakila_category VALUES
  (6, 'Documentary', '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'g1'),
  (11, 'Horror', '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'g2');

CREATE OR REPLACE TABLE debussy_raw.postgresql_sakila_film_actor (
  actor_id BIGINT, film_id BIGINT,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.postgresql_sakila_film_actor VALUES
  (1, 1, '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'x1'),
  (19, 2, '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'x2'),
  (19, 3, '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'x3');

CREATE OR REPLACE TABLE debussy_raw.postgresql_sakila_film_category (
  film_id BIGINT, category_id BIGINT,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.postgresql_sakila_film_category VALUES
  (1, 6, '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'c1'),
  (2, 11, '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'c2'),
  (3, 6, '2026-01-01 08:00:00+00', '2026-01-02 02:00:00+00', '2026-01-01 00:00:00+00', 'c3');

-- The CRM and the billing, in SQL Server. Payment 3 is for no rental, and rental 3 was not
-- paid yet.
CREATE OR REPLACE TABLE debussy_raw.mssql_sakila_customer (
  customer_id BIGINT, first_name VARCHAR, last_name VARCHAR, email VARCHAR, address_id BIGINT, active BOOLEAN,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mssql_sakila_customer VALUES
  (1, 'MARY', 'SMITH', 'mary.smith@example.com', 5, TRUE, '2026-01-01 08:00:00+00', '2026-01-02 03:00:00+00', '2026-01-01 00:00:00+00', 'k1'),
  (2, 'PATRICIA', 'JOHNSON', 'patricia@example.com', 6, TRUE, '2026-01-01 08:00:00+00', '2026-01-02 03:00:00+00', '2026-01-01 00:00:00+00', 'k2');

CREATE OR REPLACE TABLE debussy_raw.mssql_sakila_payment (
  payment_id BIGINT, customer_id BIGINT, rental_id BIGINT, amount DECIMAL(38, 9), payment_date TIMESTAMPTZ,
  last_update TIMESTAMPTZ, _ts_ingestion TIMESTAMPTZ, _ts_window_start TIMESTAMPTZ, _hash_key VARCHAR
);
INSERT INTO debussy_raw.mssql_sakila_payment VALUES
  (1, 1, 1, 0.99, '2026-01-01 10:00:00+00', '2026-01-01 10:00:00+00', '2026-01-02 03:00:00+00', '2026-01-01 00:00:00+00', 'y1'),
  (2, 2, 2, 2.99, '2026-01-01 15:00:00+00', '2026-01-01 15:00:00+00', '2026-01-02 03:00:00+00', '2026-01-01 00:00:00+00', 'y2'),
  (3, 1, NULL, 1.5, '2026-01-02 12:00:00+00', '2026-01-02 12:00:00+00', '2026-01-03 03:00:00+00', '2026-01-02 00:00:00+00', 'y3');
