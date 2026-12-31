-- P4.19 D2, D5. Drop the time column and the duplicated cold state.
-- Same table-copy convention as 0010. A legacy 'duplicated' row fails the
-- new CHECK and aborts the migration: it is never relabelled 'clean'.
-- Disposable fixture databases may be recreated explicitly; startup never resets.

CREATE TABLE logical_table_p419 (
    org           TEXT    NOT NULL,
    name          TEXT    NOT NULL,
    key_columns   TEXT    NOT NULL,
    archive       INTEGER NOT NULL DEFAULT 1 CHECK (archive IN (0, 1)),
    cold_state    TEXT    NOT NULL DEFAULT 'clean'
                  CHECK (cold_state IN ('clean', 'rebuilding')),
    cold_state_at TEXT,
    updated_at    TEXT    NOT NULL,
    updated_by    TEXT    NOT NULL,
    dataset_id    TEXT,
    PRIMARY KEY (org, name)
);

INSERT INTO logical_table_p419 (
    org, name, key_columns, archive,
    cold_state, cold_state_at,
    updated_at, updated_by, dataset_id
)
SELECT
    org, name, key_columns, archive,
    cold_state, cold_state_at,
    updated_at, updated_by, dataset_id
FROM logical_table;

DROP TABLE logical_table;

ALTER TABLE logical_table_p419 RENAME TO logical_table;

CREATE UNIQUE INDEX logical_table_dataset ON logical_table (dataset_id);
