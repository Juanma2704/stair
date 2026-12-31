-- P13.10 D5: a secret of an API key carries the id the kernel gave the key. Rows written
-- before this migration, and tokens that are no API key, have none.

ALTER TABLE service_token ADD COLUMN key_id TEXT;

CREATE INDEX service_token_key ON service_token (key_id);
