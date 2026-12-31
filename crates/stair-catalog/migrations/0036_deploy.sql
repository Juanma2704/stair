-- P13.11: the instance id of this installation (D14) and the deploy record (D15, PD4).
ALTER TABLE owner_fence ADD COLUMN instance TEXT;
CREATE TABLE deploy (
  id TEXT PRIMARY KEY, org TEXT NOT NULL, caller TEXT NOT NULL,
  request BYTEA NOT NULL, creation INTEGER NOT NULL, first_admin TEXT,
  limit_ms BIGINT NOT NULL,
  cuts INTEGER NOT NULL DEFAULT 0,
  code INTEGER, message TEXT, reply BYTEA, finished_at TEXT
);
CREATE INDEX deploy_org ON deploy (org);
