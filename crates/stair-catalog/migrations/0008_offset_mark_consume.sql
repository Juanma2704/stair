-- Rename offset mark 'staged' → 'consume' (SQLite + Postgres compatible).
-- Simple UPDATE, no table rebuild.

UPDATE kafka_offset SET mark = 'consume' WHERE mark = 'staged';
