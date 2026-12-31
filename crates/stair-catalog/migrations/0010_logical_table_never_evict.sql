-- P4.14 D3. One rebuild: drop the eviction columns, add cold_state.
-- B8 (c): every row starts clean, mirrored or not. The mirrored
-- predicate is archive = 1 AND NOT (key_columns = '[]' AND time_column IS NULL).
-- CAST: Postgres COUNT is bigint; the guard column is INTEGER (D3).

CREATE TABLE _p414_guard (
    evicted INTEGER NOT NULL CHECK (evicted = 0)
);

INSERT INTO _p414_guard
SELECT CAST(COUNT(*) AS INTEGER)
FROM logical_table
WHERE eviction_state = 'evicted';

DROP TABLE _p414_guard;

CREATE TABLE logical_table_p414 (
    org           TEXT    NOT NULL,
    name          TEXT    NOT NULL,
    key_columns   TEXT    NOT NULL,
    time_column   TEXT,
    archive       INTEGER NOT NULL DEFAULT 1 CHECK (archive IN (0, 1)),
    cold_state    TEXT    NOT NULL DEFAULT 'clean'
                  CHECK (cold_state IN ('clean', 'rebuilding', 'duplicated')),
    cold_state_at TEXT,
    updated_at    TEXT    NOT NULL,
    updated_by    TEXT    NOT NULL,
    dataset_id    TEXT,
    PRIMARY KEY (org, name)
);

INSERT INTO logical_table_p414 (
    org, name, key_columns, time_column, archive,
    cold_state, cold_state_at,
    updated_at, updated_by, dataset_id
)
SELECT
    org, name, key_columns, time_column, archive,
    'clean', NULL,
    updated_at, updated_by, dataset_id
FROM logical_table;

DROP TABLE logical_table;

ALTER TABLE logical_table_p414 RENAME TO logical_table;

CREATE UNIQUE INDEX logical_table_dataset ON logical_table (dataset_id);
