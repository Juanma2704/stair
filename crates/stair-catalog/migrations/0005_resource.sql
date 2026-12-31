-- Resource tree (SQLite + Postgres; $1 binds; no timestamptz).
-- Sibling of LogicalTableStore on the same database (P7.3 D4).
-- parent_id is NOT NULL: the org root is a derived id, not a row (D6).
-- path and trash_status are derived on read, never stored (D8).

CREATE TABLE resource (
    id           TEXT    NOT NULL,
    org          TEXT    NOT NULL,
    kind         TEXT    NOT NULL,
    parent_id    TEXT    NOT NULL,
    display_name TEXT    NOT NULL,
    trashed_at   TEXT,                     -- RFC-3339; NULL ⇔ not directly trashed
    created_at   TEXT    NOT NULL,
    created_by   TEXT    NOT NULL,
    updated_at   TEXT    NOT NULL,
    updated_by   TEXT    NOT NULL,
    PRIMARY KEY (id)
);

CREATE UNIQUE INDEX resource_live_sibling_name
    ON resource (org, parent_id, display_name)
    WHERE trashed_at IS NULL;
