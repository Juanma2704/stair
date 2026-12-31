-- Logical table ledger (SQLite + Postgres; $1 binds; no timestamptz).
-- Sibling of JobSpecStore on the same database (P4.2 D5). Presence of a
-- row is the lakehouse opt-in. TableClass is derived from key_columns +
-- time_column on decode, not stored.

CREATE TABLE logical_table (
    org                    TEXT    NOT NULL,
    name                   TEXT    NOT NULL,
    key_columns            TEXT    NOT NULL,          -- canonical JSON array; '[]' = append
    time_column            TEXT,                      -- NULL when undeclared
    mutability_window_days INTEGER,                   -- NULL until a table opts in
    boundary_fingerprint   TEXT,
    eviction_state         TEXT    NOT NULL,          -- not_started | observed | evicted
    eviction_watermark     TEXT,                      -- RFC-3339; NOT NULL iff evicted
    updated_at             TEXT    NOT NULL,
    updated_by             TEXT    NOT NULL,
    PRIMARY KEY (org, name),
    CHECK ((eviction_state = 'evicted') = (eviction_watermark IS NOT NULL))
);
