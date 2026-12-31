-- P17.2 AM-5: who created an org, its name and its WorkOS organization id. `dropped`
-- is set by drop, destroy, a failed create and the start sweep; both create limits
-- count undropped rows. No foreign key: the row outlives the org document.

CREATE TABLE org_record (
    org          TEXT NOT NULL PRIMARY KEY,
    creator      TEXT NOT NULL,
    name         TEXT NOT NULL,
    organization TEXT,
    dropped      BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX org_record_creator ON org_record (creator);
CREATE INDEX org_record_organization ON org_record (organization);
