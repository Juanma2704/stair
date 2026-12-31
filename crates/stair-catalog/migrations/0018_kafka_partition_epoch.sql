-- Partition epoch for a sink fence (SQLite + Postgres; $1 binds; no timestamptz).
-- 0016 and 0017 are reserved. 0014 stays unused so it cannot sort before 0015.

CREATE TABLE kafka_partition_epoch (
    topic     TEXT    NOT NULL,
    partition INTEGER NOT NULL,
    writer    TEXT    NOT NULL,
    epoch     BIGINT  NOT NULL,
    task      BIGINT  NOT NULL,
    worker    INTEGER NOT NULL,
    PRIMARY KEY (topic, partition, writer)
);
