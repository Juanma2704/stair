-- P19.3 PD12: a deploy key is a `service_token` row of kind `deploy`. Rows written before
-- this migration read as `service`.

ALTER TABLE service_token
    ADD COLUMN kind TEXT NOT NULL DEFAULT 'service' CHECK (kind IN ('service', 'deploy'));
