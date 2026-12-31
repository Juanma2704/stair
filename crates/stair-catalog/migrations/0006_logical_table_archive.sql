-- Additive archive column on logical_table (SQLite + Postgres).
-- Cold-wiring opt-in (P4.10 D9). Presence of the row remains membership.
-- Existing rows decode as true (DEFAULT 1). TableClass is still not stored.

ALTER TABLE logical_table
    ADD COLUMN archive INTEGER NOT NULL DEFAULT 1 CHECK (archive IN (0, 1));
