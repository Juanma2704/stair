-- P12.46 SA8: the id of the app's runtime key, beside its name in `runtime`. A key that is
-- removed and made again under one name has another id. NULL in a build with no API keys.

ALTER TABLE org_record ADD COLUMN runtime_key_id TEXT;
