-- A few rows of the sakila sample database's film_actor table, for the
-- example, in Ingres SQL (create_source.py runs it). One statement per INSERT.
CREATE TABLE film_actor (
  actor_id INTEGER NOT NULL,
  film_id INTEGER NOT NULL,
  last_update TIMESTAMP NOT NULL,
  PRIMARY KEY (actor_id, film_id)
);
INSERT INTO film_actor VALUES (1, 1, TIMESTAMP '2006-02-15 05:05:03');
INSERT INTO film_actor VALUES (1, 23, TIMESTAMP '2006-02-15 05:05:03');
INSERT INTO film_actor VALUES (2, 3, TIMESTAMP '2006-02-15 05:05:03');
INSERT INTO film_actor VALUES (2, 31, TIMESTAMP '2006-02-15 05:05:03');
INSERT INTO film_actor VALUES (3, 17, TIMESTAMP '2006-02-15 05:05:03');
INSERT INTO film_actor VALUES (4, 23, TIMESTAMP '2006-02-16 08:00:00');
