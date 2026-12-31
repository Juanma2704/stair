-- P7.16a authority records (SQLite + Postgres). Every table is written only by
-- the authority's transactions; none carries a governance column (GOV-A2).
-- Ids are UUID text, digests and opaque payloads BYTEA (a blob on SQLite),
-- versions BIGINT, timestamps RFC-3339 UTC text. `by` is reserved on
-- Postgres, so provenance columns are `submitted_by` / `actor`.

-- One row; the takeover raises `epoch`, every authority tx compares it (D2).
CREATE TABLE owner_fence (
    id    INTEGER NOT NULL PRIMARY KEY CHECK (id = 1),
    epoch BIGINT  NOT NULL
);
INSERT INTO owner_fence (id, epoch) VALUES (1, 0);

-- AUTH-1.8: per-org admission lock row; no state, never updated.
CREATE TABLE org_admission (
    org TEXT NOT NULL PRIMARY KEY
);

-- AUTH-1.1. Immutable; processing state lives in attempt_closure (LD1).
CREATE TABLE attempt (
    attempt_id        TEXT   NOT NULL PRIMARY KEY,
    org               TEXT   NOT NULL,
    proposal_id       TEXT   NOT NULL,
    request_digest    BYTEA  NOT NULL,
    attempt_key       BYTEA  NOT NULL,
    input             BYTEA  NOT NULL,
    disposition       TEXT   NOT NULL,
    admission_refusal BYTEA,
    baseline          BYTEA  NOT NULL,
    previews          BYTEA  NOT NULL,
    received_at       TEXT   NOT NULL,
    submitted_by      TEXT   NOT NULL,
    UNIQUE (org, proposal_id),
    CHECK (
        (disposition = 'Accepted' AND admission_refusal IS NULL)
        OR (disposition = 'RefusedAtAdmission' AND admission_refusal IS NOT NULL)
    )
);

-- LD1: insert-once. No row = Open.
CREATE TABLE attempt_closure (
    attempt_id TEXT  NOT NULL PRIMARY KEY REFERENCES attempt (attempt_id),
    closure    TEXT  NOT NULL CHECK (closure IN ('Planned', 'Refused', 'Superseded', 'Abandoned')),
    refusal    BYTEA,
    closed_at  TEXT  NOT NULL,
    CHECK ((closure = 'Refused') = (refusal IS NOT NULL))
);

-- AUTH-1.7 / D17: verbatim authored bytes, Accepted attempts only.
CREATE TABLE authority_document (
    org        TEXT  NOT NULL,
    attempt_id TEXT  NOT NULL REFERENCES attempt (attempt_id),
    bytes      BYTEA NOT NULL,
    digest     BYTEA NOT NULL,
    PRIMARY KEY (org, attempt_id)
);

-- AUTH-2. Never deleted, `lr_id` never reused. The mint map (AUTH-1.2) is
-- `minted_by_attempt` + `declaration_key`.
CREATE TABLE logical_resource (
    lr_id             TEXT  NOT NULL PRIMARY KEY,
    org               TEXT  NOT NULL,
    kind              TEXT  NOT NULL,
    state             TEXT  NOT NULL CHECK (state IN ('Pending', 'Live', 'Retired', 'Abandoned')),
    governing_dataset TEXT,
    deprecated_by     TEXT,
    created_by_change TEXT,
    retired_by_change TEXT,
    minted_by_attempt TEXT  REFERENCES attempt (attempt_id),
    declaration_key   BYTEA
);

-- AUTH-1.3: live labels and reservations; one non-released row per label.
CREATE TABLE lr_label (
    org             TEXT  NOT NULL,
    namespace       TEXT  NOT NULL,
    label           TEXT  NOT NULL,
    owner_attempt   TEXT  NOT NULL REFERENCES attempt (attempt_id),
    declaration_key BYTEA NOT NULL,
    lr_id           TEXT  REFERENCES logical_resource (lr_id),
    released_at     TEXT
);
CREATE UNIQUE INDEX lr_label_unreleased
    ON lr_label (org, namespace, label) WHERE released_at IS NULL;

-- AUTH-5.1 plus LD2 `freeze_digest`.
CREATE TABLE change_record (
    change_id     TEXT  NOT NULL PRIMARY KEY,
    org           TEXT  NOT NULL,
    attempt_id    TEXT  NOT NULL REFERENCES attempt (attempt_id),
    group_key     BYTEA NOT NULL,
    freeze_digest BYTEA NOT NULL,
    origin        TEXT  NOT NULL,
    status        TEXT  NOT NULL CHECK (status IN ('OPEN', 'COMMITTED', 'ABORTED')),
    opened_at     TEXT  NOT NULL,
    closed_at     TEXT,
    impact        BYTEA NOT NULL,
    UNIQUE (org, attempt_id, group_key)
);

-- AUTH-5.2.
CREATE TABLE change_member (
    change_id                 TEXT   NOT NULL REFERENCES change_record (change_id),
    lr_id                     TEXT   NOT NULL REFERENCES logical_resource (lr_id),
    kind                      TEXT   NOT NULL,
    action                    TEXT   NOT NULL
        CHECK (action IN ('Declare', 'Change', 'Rebind', 'SchemaOnly', 'Retire')),
    reason                    TEXT   NOT NULL,
    tier                      TEXT   NOT NULL,
    target_definition_version BIGINT NOT NULL,
    target_schema_version     BIGINT,
    base_version              BIGINT,
    binding_kind              TEXT   NOT NULL CHECK (binding_kind IN ('Pointer', 'Execution')),
    PRIMARY KEY (change_id, lr_id)
);

-- AUTH-3.1: immutable versions.
CREATE TABLE definition_version (
    lr_id                   TEXT   NOT NULL REFERENCES logical_resource (lr_id),
    definition_version      BIGINT NOT NULL,
    kind                    TEXT   NOT NULL,
    body                    BYTEA  NOT NULL,
    body_digest             BYTEA  NOT NULL,
    base_definition_version BIGINT,
    accepted_by_change      TEXT   NOT NULL REFERENCES change_record (change_id),
    accepted_at             TEXT   NOT NULL,
    PRIMARY KEY (lr_id, definition_version)
);

-- AUTH-18.5.
CREATE TABLE declared_schema (
    lr_id              TEXT     NOT NULL,
    definition_version BIGINT   NOT NULL,
    format             SMALLINT NOT NULL,
    bytes              BYTEA    NOT NULL,
    digest             BYTEA    NOT NULL,
    PRIMARY KEY (lr_id, definition_version),
    FOREIGN KEY (lr_id, definition_version)
        REFERENCES definition_version (lr_id, definition_version)
);

-- AUTH-4.1 / AUTH-18.1.
CREATE TABLE schema_revision (
    lr_id               TEXT     NOT NULL REFERENCES logical_resource (lr_id),
    schema_version      BIGINT   NOT NULL,
    format              SMALLINT NOT NULL,
    frozen_schema       BYTEA    NOT NULL,
    payload_digest      BYTEA    NOT NULL,
    max_column_id       BIGINT   NOT NULL,
    base_schema_version BIGINT,
    created_by_change   TEXT     NOT NULL REFERENCES change_record (change_id),
    PRIMARY KEY (lr_id, schema_version)
);

-- AUTH-8.1. Created now; the core never inserts.
CREATE TABLE resource_version (
    lr_id              TEXT   NOT NULL REFERENCES logical_resource (lr_id),
    version            BIGINT NOT NULL,
    change_id          TEXT   NOT NULL REFERENCES change_record (change_id),
    action             TEXT   NOT NULL,
    binding            TEXT   NOT NULL,
    definition_version BIGINT NOT NULL,
    schema_version     BIGINT,
    base_version       BIGINT,
    operation          TEXT   NOT NULL,
    plan_parameters    BYTEA  NOT NULL,
    actor              TEXT   NOT NULL,
    attempt            TEXT   NOT NULL,
    effect_metrics     BYTEA,
    committed_at       TEXT   NOT NULL,
    -- AUTH-8.2. L1 inserts omit both columns; NULL keeps those inserts valid.
    -- A set column is legal only on its binding: Generation has no epoch,
    -- Execution has no generation, Retired has neither.
    generation_id      TEXT,
    epoch              BIGINT,
    PRIMARY KEY (lr_id, version),
    CHECK (
        (binding = 'Generation' AND epoch IS NULL)
        OR (binding = 'Execution' AND generation_id IS NULL)
        OR (binding = 'Retired' AND generation_id IS NULL AND epoch IS NULL)
    )
);

-- AUTH-5.10. Created now; the core only reads.
CREATE TABLE change_obligation (
    obligation_id TEXT NOT NULL PRIMARY KEY,
    change_id     TEXT NOT NULL REFERENCES change_record (change_id),
    lr_id         TEXT NOT NULL REFERENCES logical_resource (lr_id),
    kind          TEXT NOT NULL,
    state         TEXT NOT NULL CHECK (state IN ('Open', 'Closed')),
    opened_at     TEXT NOT NULL,
    closed_at     TEXT
);

-- AUTH-5.8 plus LD3. Append-only; `owner` is `kind:id`.
CREATE TABLE authority_hold (
    owner         TEXT   NOT NULL,
    reason_digest BYTEA  NOT NULL,
    seq           BIGINT NOT NULL,
    reason        BYTEA  NOT NULL,
    raised_at     TEXT   NOT NULL,
    released_at   TEXT,
    PRIMARY KEY (owner, seq)
);
CREATE UNIQUE INDEX authority_hold_open
    ON authority_hold (owner, reason_digest) WHERE released_at IS NULL;

-- PD5: immutable, typed. Folded from 0014 (PD11). `owner_kind` is `Attempt`
-- (T0) or `Change` (T1); a row counts while its owner is open. Exactly one
-- of `lr_id` or (`namespace`, `label`) is set.
CREATE TABLE footprint (
    org        TEXT   NOT NULL,
    owner_kind TEXT   NOT NULL CHECK (owner_kind IN ('Attempt', 'Change')),
    owner_id   TEXT   NOT NULL,
    ord        BIGINT NOT NULL,
    role       TEXT   NOT NULL CHECK (role IN ('Member', 'Pinned', 'WritesLabel', 'ReadsLabel')),
    lr_id      TEXT,
    namespace  TEXT,
    label      TEXT,
    PRIMARY KEY (owner_kind, owner_id, ord),
    CHECK ((lr_id IS NOT NULL) <> (namespace IS NOT NULL AND label IS NOT NULL))
);
CREATE INDEX footprint_org ON footprint (org);

-- AUTH-3.2: typed refs of one definition version; `target_lr` NULL is the
-- org ledger. Never `Declared` (NAMES-I3.6). Folded from 0014 (PD11).
CREATE TABLE definition_ref (
    lr_id              TEXT   NOT NULL,
    definition_version BIGINT NOT NULL,
    ord                BIGINT NOT NULL,
    kind               TEXT   NOT NULL CHECK (kind IN ('StoredRef', 'Edge', 'TemporalSelection')),
    target_lr          TEXT   REFERENCES logical_resource (lr_id),
    detail             BYTEA  NOT NULL,
    PRIMARY KEY (lr_id, definition_version, ord),
    FOREIGN KEY (lr_id, definition_version)
        REFERENCES definition_version (lr_id, definition_version)
);
