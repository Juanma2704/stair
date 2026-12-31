-- P7.15B C3 (T4). One lakehouse facet per Table LR, keyed by lr_id.
-- Empty on creation: legacy rows are adopted later by MIGRATE (LN6).
CREATE TABLE table_lakehouse (
    lr_id         TEXT    NOT NULL PRIMARY KEY REFERENCES logical_resource (lr_id),
    key_columns   TEXT    NOT NULL,
    archive       INTEGER NOT NULL DEFAULT 1 CHECK (archive IN (0, 1)),
    cold_state    TEXT    NOT NULL DEFAULT 'clean'
                  CHECK (cold_state IN ('clean', 'rebuilding')),
    cold_state_at TEXT
);
