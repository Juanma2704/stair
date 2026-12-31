-- Additive dataset_id column on logical_table (SQLite + Postgres).
-- Governance link (P7.7 D4). NULL is transient until the boot backfill (D9).
-- Both dialects treat NULLs as distinct in a unique index.

ALTER TABLE logical_table ADD COLUMN dataset_id TEXT;

CREATE UNIQUE INDEX logical_table_dataset ON logical_table (dataset_id);
