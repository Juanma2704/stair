-- P19.3 AM-8 (PD19): a workflow output that left its org document. Its Iceberg table, rows and
-- access rows stay; it is served read-only by name until an admin purges it, and its name is
-- held until then. `name` is the folded output name, `authored` the name as written. `key` holds
-- the ordered key column names as a JSON array, as TEXT so one migration serves both backends.

CREATE TABLE retired_output (
    org TEXT NOT NULL,
    name TEXT NOT NULL,
    authored TEXT NOT NULL,
    namespace TEXT NOT NULL,
    iceberg_table TEXT NOT NULL,
    key TEXT NOT NULL,
    PRIMARY KEY (org, name)
);
