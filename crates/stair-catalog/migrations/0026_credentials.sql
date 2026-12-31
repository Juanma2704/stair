-- P12.44 D3, D9, D10: sealed login-role passwords, sealed per-org query tokens and
-- service-token hashes. The catalog stores bytes it cannot open. No GRANT: the pooler
-- login and its SELECT on `pooler_verifier` are deploy steps (this runs on SQLite too).

CREATE TABLE org_role (
    role     TEXT  NOT NULL PRIMARY KEY,
    org      TEXT  NOT NULL,
    kind     TEXT  NOT NULL CHECK (kind IN ('writer', 'table_api', 'egress', 'relay')),
    sealed   BYTEA NOT NULL,
    verifier TEXT  NOT NULL,
    key_id   TEXT  NOT NULL
);

CREATE INDEX org_role_org ON org_role (org);

CREATE TABLE org_query_token (
    org    TEXT  NOT NULL PRIMARY KEY,
    sealed BYTEA NOT NULL,
    key_id TEXT  NOT NULL,
    hash   BYTEA NOT NULL
);

CREATE TABLE service_token (
    id   TEXT  NOT NULL PRIMARY KEY,
    org  TEXT,
    name TEXT  NOT NULL,
    hash BYTEA NOT NULL
);

CREATE INDEX service_token_org ON service_token (org);

CREATE VIEW pooler_verifier (rolname, rolpassword) AS
    SELECT role, verifier FROM org_role WHERE kind IN ('writer', 'table_api', 'egress');
