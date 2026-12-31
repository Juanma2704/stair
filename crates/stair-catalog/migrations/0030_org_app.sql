-- P19.3 AM-6 (PD15): the app an org serves, whether it is the app's production org, and the
-- runtime principal (`service:<name>`) its outputs are granted to. Set by `SetOrgApp`.

ALTER TABLE org_record ADD COLUMN app TEXT;
ALTER TABLE org_record ADD COLUMN production BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE org_record ADD COLUMN runtime TEXT;
