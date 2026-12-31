-- P12.24 RW-11b (PD-RW31, program § 10.11). Rename only: no data move, no drop.
-- Tables first, then columns.

ALTER TABLE logical_resource RENAME TO stair_table;
ALTER TABLE lr_label RENAME TO table_label;
ALTER TABLE resource_version RENAME TO table_version;

ALTER TABLE stair_table RENAME COLUMN lr_id TO table_id;
ALTER TABLE table_label RENAME COLUMN lr_id TO table_id;
ALTER TABLE change_member RENAME COLUMN lr_id TO table_id;
ALTER TABLE definition_version RENAME COLUMN lr_id TO table_id;
ALTER TABLE declared_schema RENAME COLUMN lr_id TO table_id;
ALTER TABLE schema_revision RENAME COLUMN lr_id TO table_id;
ALTER TABLE table_version RENAME COLUMN lr_id TO table_id;
ALTER TABLE change_obligation RENAME COLUMN lr_id TO table_id;
ALTER TABLE footprint RENAME COLUMN lr_id TO table_id;
ALTER TABLE definition_ref RENAME COLUMN lr_id TO table_id;
ALTER TABLE table_lakehouse RENAME COLUMN lr_id TO table_id;
ALTER TABLE pipeline_reservation RENAME COLUMN lr_id TO table_id;
