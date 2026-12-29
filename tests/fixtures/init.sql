-- dbchunk test fixture.
--
-- Comparison t1 (source) vs t2 (target) with key = [id]:
--   * 100 rows changed (amount + 0.01 for id % 100 = 0)
--   * 1 row missing on the right (id = 5 deleted from t2)
--   * 1 row missing on the left (id = 99999 inserted into t2, with NULL name)
--   * 1 row with a float difference within tolerance (id = 7) -> no diff
-- Expected total: 102 diff records (100 changed, 1 missing_right, 1 missing_left).
--
-- t3/t4 exercise duplicate keys (primary key intentionally absent).

DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;
DROP TABLE IF EXISTS t3;
DROP TABLE IF EXISTS t4;

CREATE TABLE t1 (
    id integer NOT NULL,
    name text,
    amount numeric(12, 2),
    f double precision
);

INSERT INTO t1 (id, name, amount, f)
SELECT g,
       'name_' || g,
       ((g % 1000)::numeric / 100),
       1.0::double precision
FROM generate_series(1, 10000) AS g;

CREATE TABLE t2 (
    id integer NOT NULL,
    name text,
    amount numeric(12, 2),
    f double precision
);

INSERT INTO t2 SELECT * FROM t1;

UPDATE t2 SET amount = amount + 0.01 WHERE id % 100 = 0;
DELETE FROM t2 WHERE id = 5;
INSERT INTO t2 (id, name, amount, f) VALUES (99999, NULL, 1.00, 1.0);
UPDATE t2 SET f = f + 1e-9 WHERE id = 7;

-- Duplicate-key fixture: both sides have two rows with key 5.
CREATE TABLE t3 (
    id integer NOT NULL,
    v text
);
INSERT INTO t3 (id, v) VALUES
    (1, 'a'), (2, 'b'), (5, 'dup-a'), (5, 'dup-b'), (6, 'c');

CREATE TABLE t4 (
    id integer NOT NULL,
    v text
);
INSERT INTO t4 (id, v) VALUES
    (1, 'a'), (2, 'b'), (5, 'dup-a'), (5, 'dup-b'), (6, 'c');

-- Additional fixtures for partitioning and fast-mode tests.
DROP TABLE IF EXISTS str_keys;
CREATE TABLE str_keys (k text NOT NULL PRIMARY KEY);
INSERT INTO str_keys (k) VALUES ('B'), ('a'), ('A'), ('b'), ('z'), ('Z');

DROP TABLE IF EXISTS skew_ids;
CREATE TABLE skew_ids (id integer NOT NULL);
INSERT INTO skew_ids SELECT g FROM generate_series(1, 100) AS g;
INSERT INTO skew_ids SELECT g FROM generate_series(100000, 109899) AS g;

DROP TABLE IF EXISTS t_ident;
CREATE TABLE t_ident AS SELECT * FROM t1;
