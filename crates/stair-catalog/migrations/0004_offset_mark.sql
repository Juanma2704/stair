-- Offset ledger key gains mark (SQLite + Postgres, $1 binds, no timestamptz).
-- Rebuild: PRIMARY KEY (topic, partition, mark). Existing rows become 'staged'.

CREATE TABLE kafka_offset_new (
    topic              TEXT    NOT NULL,
    partition          INTEGER NOT NULL,
    mark               TEXT    NOT NULL,
    next_offset        BIGINT  NOT NULL,
    worker_id          INTEGER NOT NULL,
    task_id            BIGINT  NOT NULL,
    scope_id           INTEGER NOT NULL,
    assignment_version BIGINT  NOT NULL,
    org_id             TEXT    NOT NULL DEFAULT '',
    committed_at       TEXT    NOT NULL,
    PRIMARY KEY (topic, partition, mark)
);

INSERT INTO kafka_offset_new (
    topic, partition, mark, next_offset, worker_id, task_id,
    scope_id, assignment_version, org_id, committed_at
)
SELECT
    topic, partition, 'staged', next_offset, worker_id, task_id,
    scope_id, assignment_version, org_id, committed_at
FROM kafka_offset;

DROP TABLE kafka_offset;

ALTER TABLE kafka_offset_new RENAME TO kafka_offset;
