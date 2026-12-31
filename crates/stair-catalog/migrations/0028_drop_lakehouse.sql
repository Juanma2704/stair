-- Remove the retired lakehouse cold/hot state. Nothing reads or writes either table.
DROP TABLE table_lakehouse;
DROP TABLE logical_table;
