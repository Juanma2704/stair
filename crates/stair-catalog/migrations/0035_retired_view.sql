-- P12.46 SA7, PD12: a materialized view that left its org document. Its Iceberg table, rows and
-- access rows stay; it is served read-only by name until an admin purges it, and its name is
-- held until then. `name` is the folded view name, `authored` the name as written. A view has no
-- key. No row of `retired_output` is converted: no old install is upgraded (SA12).

DROP TABLE retired_output;

CREATE TABLE retired_view (
    org TEXT NOT NULL,
    name TEXT NOT NULL,
    authored TEXT NOT NULL,
    namespace TEXT NOT NULL,
    iceberg_table TEXT NOT NULL,
    PRIMARY KEY (org, name)
);
