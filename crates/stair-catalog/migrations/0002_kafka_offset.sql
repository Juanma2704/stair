-- Offset ledger (SQLite + Postgres; $1 binds; no timestamptz).
-- Sibling of JobSpecStore on the same database (P1.2 §11.6 / P2.3).

CREATE TABLE kafka_offset (
    topic              TEXT    NOT NULL,
    partition          INTEGER NOT NULL,
    next_offset        BIGINT  NOT NULL,
    worker_id          INTEGER NOT NULL,
    task_id            BIGINT  NOT NULL,
    scope_id           INTEGER NOT NULL,
    assignment_version BIGINT  NOT NULL,
    org_id             TEXT    NOT NULL DEFAULT '',
    committed_at       TEXT    NOT NULL,
    PRIMARY KEY (topic, partition)
);
