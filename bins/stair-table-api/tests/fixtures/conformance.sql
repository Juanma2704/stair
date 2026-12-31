-- Conformance fixture (REST design § 8.2). Run once by the operator; the harness reseeds the data.
DROP SCHEMA IF EXISTS conf CASCADE;
CREATE SCHEMA conf;
CREATE TABLE conf.items (id bigint PRIMARY KEY, name varchar, qty bigint, price double precision,
                         active boolean, created timestamptz);
CREATE TABLE conf.pairs (a bigint, b varchar, val varchar, PRIMARY KEY (a, b));
CREATE TABLE conf.scratch (id bigint PRIMARY KEY, name varchar);
CREATE TABLE conf.nokey (id bigint, name varchar);
CREATE TABLE conf.uniq (id bigint PRIMARY KEY, email varchar UNIQUE);
CREATE TABLE conf.child (id bigint PRIMARY KEY, parent bigint REFERENCES conf.uniq (id));
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'conf_anon') THEN CREATE ROLE conf_anon NOLOGIN; END IF;
END $$;
GRANT USAGE ON SCHEMA conf TO conf_anon;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA conf TO conf_anon;
