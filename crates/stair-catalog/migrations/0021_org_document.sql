-- P12.24 D-RW27: the authored org document and its revision token. One row per
-- org, written only by org apply. No foreign key and no delete: the row survives
-- `DropOrg` with its last document.

CREATE TABLE org_document (
    org      TEXT NOT NULL PRIMARY KEY,
    revision TEXT NOT NULL,
    document TEXT NOT NULL,
    "by"     TEXT NOT NULL
);
