-- GOV-R6 audit trail for Trash/Restore (SQLite + Postgres; $1 binds).
-- changed_by / changed_at: Postgres reserves BY; provenance only (GOV-B3.2).

CREATE TABLE governance_event (
    id          TEXT NOT NULL PRIMARY KEY,
    org         TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    kind        TEXT NOT NULL,
    action      TEXT NOT NULL CHECK (action IN ('trash', 'restore')),
    changed_by  TEXT NOT NULL,
    changed_at  TEXT NOT NULL
);
