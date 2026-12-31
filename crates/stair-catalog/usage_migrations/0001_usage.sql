-- P20.1 usage store (PD6). Runs on SQLite and on Postgres, where it lives in schema `usage`.
-- Times are UTC microseconds since the epoch.

CREATE TABLE usage_events (
    event_id       UUID     NOT NULL,
    org            TEXT     NOT NULL,
    unit           SMALLINT NOT NULL,
    time_us        BIGINT,
    start_us       BIGINT,
    stop_us        BIGINT,
    value          BIGINT   NOT NULL,
    classes        TEXT,
    subject        TEXT,
    producer       TEXT     NOT NULL,
    received_at_us BIGINT   NOT NULL,
    -- Per org and unit: a producer can only collide with ids it may report itself (UM-2).
    PRIMARY KEY (org, unit, event_id)
);

CREATE INDEX usage_events_received ON usage_events (received_at_us);
CREATE INDEX usage_events_org_unit_start ON usage_events (org, unit, start_us);

-- `subject` is '' for a unit that has none: a primary key column cannot be NULL.
CREATE TABLE usage_hourly (
    org          TEXT     NOT NULL,
    unit         SMALLINT NOT NULL,
    subject      TEXT     NOT NULL,
    hour_us      BIGINT   NOT NULL,
    billed_month TEXT     NOT NULL,
    value        BIGINT   NOT NULL,
    flagged      BOOLEAN  NOT NULL,
    PRIMARY KEY (org, unit, subject, hour_us, billed_month)
);

CREATE TABLE usage_periods (
    month        TEXT   NOT NULL PRIMARY KEY,
    closed_at_us BIGINT NOT NULL
);

-- At most one row: how far the fold has read `usage_events`.
CREATE TABLE usage_watermark (
    received_at_us BIGINT NOT NULL
);

-- One row: the fence epoch of the generation that may write.
CREATE TABLE usage_fence (
    id    INTEGER NOT NULL PRIMARY KEY,
    epoch BIGINT  NOT NULL
);

INSERT INTO usage_fence (id, epoch) VALUES (1, 0);
