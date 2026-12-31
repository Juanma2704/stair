-- P13.7 A4-D3: the org a single-org installation is bound to. At most one row.
CREATE TABLE instance_org (one BOOLEAN NOT NULL PRIMARY KEY DEFAULT TRUE CHECK (one), org TEXT NOT NULL, bound_at TEXT NOT NULL);
