-- Catalog schema (SQLite + Postgres). Append-only — schema changes get a new file.

CREATE TABLE namespace (
    ns       TEXT   PRIMARY KEY,   -- 'cluster' | 'org:<org_id>'
    revision BIGINT NOT NULL
);

CREATE TABLE pipeline (
    pipeline_id BIGINT NOT NULL PRIMARY KEY,
    ns          TEXT   NOT NULL REFERENCES namespace (ns),
    kind        TEXT   NOT NULL,
    state       TEXT   NOT NULL,               -- ProvisionPhase string
    parallelism TEXT   NOT NULL
);

CREATE TABLE task_spec (
    spec_id     BIGINT NOT NULL PRIMARY KEY,
    pipeline_id BIGINT NOT NULL REFERENCES pipeline (pipeline_id) ON DELETE CASCADE,
    spec_key    TEXT   NOT NULL,   -- durable natural key; unique per pipeline (P1.4 L4)
    body        TEXT   NOT NULL,   -- TaskSpec JSON
    parallelism TEXT,
    input       TEXT,
    UNIQUE (pipeline_id, spec_key)
);

CREATE TABLE partition_binding (
    spec_id    BIGINT NOT NULL PRIMARY KEY REFERENCES task_spec (spec_id) ON DELETE CASCADE,
    partitions TEXT   NOT NULL     -- sorted PartitionId JSON array
);
