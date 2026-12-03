-- A few rows of the sakila sample database's film_actor table, for the
-- example. Create the database with:
--   python -c "import sqlite3; sqlite3.connect('sakila.db').executescript(open('sakila.sql').read())"
CREATE TABLE film_actor (
  actor_id INTEGER NOT NULL,
  film_id INTEGER NOT NULL,
  last_update TEXT NOT NULL,
  PRIMARY KEY (actor_id, film_id)
);
INSERT INTO film_actor VALUES
  (1, 1, '2006-02-15 05:05:03'),
  (1, 23, '2006-02-15 05:05:03'),
  (2, 3, '2006-02-15 05:05:03'),
  (2, 31, '2006-02-15 05:05:03'),
  (3, 17, '2006-02-15 05:05:03'),
  (4, 23, '2006-02-16 08:00:00');
