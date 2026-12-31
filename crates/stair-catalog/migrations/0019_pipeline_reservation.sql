-- Pipeline id reservations (P1.2 §7.1; SQLite + Postgres; $1 binds; no timestamptz).
-- A row outlives its pipeline and `DropOrg`: no foreign key, no delete, no update.
-- Range overlap has no portable constraint; the pure planner enforces it under
-- the store write lock.

CREATE TABLE pipeline_reservation (
    first_id BIGINT NOT NULL PRIMARY KEY,
    last_id  BIGINT NOT NULL,
    ns       TEXT   NOT NULL,
    lr_id    TEXT   UNIQUE,
    CHECK (first_id >= 1 AND last_id >= first_id AND last_id <= 4294967295),
    CHECK (lr_id IS NULL OR last_id = first_id)
);
