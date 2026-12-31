-- P12.36 PD1. CATALOG WIPE REQUIRED: this migration drops `pipeline_reservation` and copies no row.
-- Run it only on a catalog that is wiped first (test catalogs only); every deployment applies again.
-- `table_id` is the column 0020 renamed; `sink` is set only on an egress reservation (P12.36 D-EG1).
-- SQLite and Postgres treat NULLs as distinct in a UNIQUE, so two partial unique indexes replace it.

DROP TABLE pipeline_reservation;

CREATE TABLE pipeline_reservation (
    first_id BIGINT NOT NULL PRIMARY KEY,
    last_id  BIGINT NOT NULL,
    ns       TEXT   NOT NULL,
    table_id TEXT,
    sink     TEXT,
    CHECK (first_id >= 1 AND last_id >= first_id AND last_id <= 4294967295),
    CHECK (table_id IS NULL OR last_id = first_id),
    CHECK (sink IS NULL OR table_id IS NOT NULL)
);

CREATE UNIQUE INDEX pipeline_reservation_table ON pipeline_reservation (table_id) WHERE sink IS NULL;
CREATE UNIQUE INDEX pipeline_reservation_egress ON pipeline_reservation (table_id, sink) WHERE sink IS NOT NULL;
