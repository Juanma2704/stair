-- P13.13 D5, PD9: the password of each project's app database login, sealed with the
-- controller's key as a query token is.
CREATE TABLE org_database_login (org TEXT NOT NULL PRIMARY KEY, sealed BYTEA NOT NULL, key_id TEXT NOT NULL);
