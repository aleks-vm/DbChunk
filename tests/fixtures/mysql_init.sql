-- MySQL/MariaDB fixtures for cross-dialect and native-source tests.
DROP TABLE IF EXISTS my_t1;
DROP TABLE IF EXISTS my_t2;
DROP TABLE IF EXISTS my_ident;
DROP TABLE IF EXISTS my_t3;
DROP TABLE IF EXISTS my_t4;
DROP TABLE IF EXISTS my_pk;
DROP TABLE IF EXISTS my_str;
DROP TABLE IF EXISTS my_null;
DROP TABLE IF EXISTS my_idx;

CREATE TABLE my_t1 (
    id INT NOT NULL,
    name TEXT,
    amount DECIMAL(12, 2),
    f DOUBLE
);
INSERT INTO my_t1 (id, name, amount, f)
SELECT seq, CONCAT('name_', seq), (seq % 1000) / 100.0, 1.0 FROM seq_1_to_10000;

CREATE TABLE my_ident LIKE my_t1;
INSERT INTO my_ident SELECT * FROM my_t1;

CREATE TABLE my_t2 LIKE my_t1;
INSERT INTO my_t2 SELECT * FROM my_t1;
UPDATE my_t2 SET amount = amount + 0.01 WHERE id % 100 = 0;
DELETE FROM my_t2 WHERE id = 5;
INSERT INTO my_t2 (id, name, amount, f) VALUES (99999, NULL, 1.00, 1.0);
UPDATE my_t2 SET f = f + 1e-9 WHERE id = 7;

CREATE TABLE my_t3 (id INT NOT NULL, v TEXT);
INSERT INTO my_t3 (id, v) VALUES (1, 'a'), (2, 'b'), (5, 'dup-a'), (5, 'dup-b'), (6, 'c');

CREATE TABLE my_t4 (id INT NOT NULL, v TEXT);
INSERT INTO my_t4 (id, v) VALUES (1, 'a'), (2, 'b'), (5, 'dup-a'), (5, 'dup-b'), (6, 'c');

CREATE TABLE my_pk (
    id INT NOT NULL PRIMARY KEY,
    v TEXT,
    b TINYINT(1),
    d DATETIME,
    ts TIMESTAMP NULL,
    dt DATE,
    tm TIME,
    dec_col DECIMAL(20, 4),
    bin_col VARBINARY(16)
);
INSERT INTO my_pk (id, v, b, d, ts, dt, tm, dec_col, bin_col)
VALUES (1, 'hello', 1, '2024-01-02 03:04:05', '2024-01-02 03:04:05', '2024-01-02', '03:04:05', 123.4500, UNHEX('DEADBEEF'));

CREATE TABLE my_str (k VARCHAR(16) COLLATE utf8mb4_bin NOT NULL PRIMARY KEY, v VARCHAR(16));
INSERT INTO my_str (k, v) VALUES ('A', '1'), ('B', '2'), ('Z', '3'), ('a', '4'), ('b', '5'), ('z', '6');

CREATE TABLE my_null (id INT, v TEXT);
INSERT INTO my_null (id, v) VALUES (1, 'a'), (NULL, 'b'), (2, 'c');

CREATE TABLE my_idx (id INT NOT NULL PRIMARY KEY, v TEXT);
INSERT INTO my_idx (id, v) VALUES (1, 'a'), (2, 'b');
