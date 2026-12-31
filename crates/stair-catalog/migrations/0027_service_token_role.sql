-- P13.6 AM-10 (PD21): a service token's role. Every new org token names one; rows written
-- before this migration read as `reader`. A global token stores the default and reads none.

ALTER TABLE service_token
    ADD COLUMN role TEXT NOT NULL DEFAULT 'reader' CHECK (role IN ('admin', 'writer', 'reader'));
