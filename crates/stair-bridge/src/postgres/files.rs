// SPDX-License-Identifier: Apache-2.0
//! Phase 15 file tables: DDL, grants, observe and audit (program § 4.6).
//!
//! The controller's owning role creates `stair_files.files` and `stair_files.uploads`, so it owns
//! both. The Table API role is a separate `LOGIN` role that holds `SELECT, INSERT` and column
//! `UPDATE` only (D5). Audits never repair.

use crate::write::WriteError;

use super::{OrgRoles, Param, Statement, ident, plain, text};

/// The engine schema of the file tables (D1).
pub const FILES_SCHEMA: &str = "stair_files";

const FILES_COLUMNS: &str = "path text collate C not null, version text not null, key text, \
size bigint, sha256 text, content_type text, is_delete_marker boolean not null, \
created_at timestamp with time zone not null, archived_at timestamp with time zone";
const UPLOADS_COLUMNS: &str = "id text not null, path text collate C not null, \
key text not null, size bigint not null, sha256 text not null, content_type text not null, \
state text not null, created_at timestamp with time zone not null, \
register_by timestamp with time zone not null";
const FILES_CHECK: &str = "CHECK (((key IS NULL) = is_delete_marker))";
const UPLOADS_CHECK: &str = "CHECK ((state = ANY (ARRAY['pending'::text, 'registered'::text, \
'rejected'::text, 'expired'::text])))";

/// `indexname=definition`, as `pg_indexes` reports them.
const INDEXES: [&str; 3] = [
    "files_current=CREATE UNIQUE INDEX files_current ON stair_files.files USING btree (path) \
WHERE (archived_at IS NULL)",
    "files_live=CREATE INDEX files_live ON stair_files.files USING btree (path) \
WHERE ((archived_at IS NULL) AND (NOT is_delete_marker))",
    "uploads_pending=CREATE INDEX uploads_pending ON stair_files.uploads USING btree \
(register_by) WHERE (state = 'pending'::text)",
];

const CREATE_FILES: &str = "\
CREATE TABLE stair_files.files (\
 path text COLLATE \"C\" NOT NULL, \
 version text NOT NULL PRIMARY KEY, \
 key text, \
 size bigint, \
 sha256 text, \
 content_type text, \
 is_delete_marker boolean NOT NULL DEFAULT false, \
 created_at timestamptz NOT NULL DEFAULT now(), \
 archived_at timestamptz, \
 CHECK ((key IS NULL) = is_delete_marker))";

const CREATE_UPLOADS: &str = "\
CREATE TABLE stair_files.uploads (\
 id text NOT NULL PRIMARY KEY, \
 path text COLLATE \"C\" NOT NULL, \
 key text NOT NULL, \
 size bigint NOT NULL, \
 sha256 text NOT NULL, \
 content_type text NOT NULL, \
 state text NOT NULL CHECK (state IN ('pending','registered','rejected','expired')), \
 created_at timestamptz NOT NULL DEFAULT now(), \
 register_by timestamptz NOT NULL)";

/// The schema, both tables, three indexes and the D5 grants, for one transaction.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first role that is not a plain identifier.
pub fn render_files(roles: &OrgRoles) -> Result<Vec<Statement>, WriteError> {
    let table_api = ident(&roles.table_api, "identifier: table api role")?;
    Ok([
        "CREATE SCHEMA stair_files".to_owned(),
        CREATE_FILES.to_owned(),
        "CREATE UNIQUE INDEX files_current ON stair_files.files (path) \
         WHERE archived_at IS NULL"
            .to_owned(),
        "CREATE INDEX files_live ON stair_files.files (path) \
         WHERE archived_at IS NULL AND NOT is_delete_marker"
            .to_owned(),
        CREATE_UPLOADS.to_owned(),
        "CREATE INDEX uploads_pending ON stair_files.uploads (register_by) \
         WHERE state = 'pending'"
            .to_owned(),
        "REVOKE ALL ON SCHEMA stair_files FROM PUBLIC".to_owned(),
        "REVOKE ALL ON stair_files.files, stair_files.uploads FROM PUBLIC".to_owned(),
        format!("GRANT USAGE ON SCHEMA stair_files TO {table_api}"),
        format!("GRANT SELECT, INSERT ON stair_files.files, stair_files.uploads TO {table_api}"),
        format!("GRANT UPDATE (archived_at) ON stair_files.files TO {table_api}"),
        format!("GRANT UPDATE (state) ON stair_files.uploads TO {table_api}"),
    ]
    .into_iter()
    .map(plain)
    .collect())
}

/// `present` or `absent` for the schema `stair_files`. No binds.
pub fn observe_files() -> Statement {
    Statement::new(
        "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_namespace \
         WHERE nspname = 'stair_files') THEN 'present' ELSE 'absent' END"
            .to_owned(),
        Vec::new(),
    )
}

/// Binds: owning role, Table API role, the two column signatures, the two CHECKs, and the three
/// `name=definition` index strings. Empty when everything matches, otherwise the first difference.
const AUDIT_FILES: &str = "\
WITH want(tbl, cols, pk, chk, colpriv) AS (VALUES \
  ('files', $3::text, 'version', $5::text, 'archived_at:UPDATE'), \
  ('uploads', $4::text, 'id', $6::text, 'state:UPDATE')), \
n AS (SELECT nspowner, coalesce(nspacl, pg_catalog.acldefault('n', nspowner)) AS acl \
  FROM pg_catalog.pg_namespace WHERE nspname = 'stair_files'), \
sgrants AS (SELECT a.grantee, a.privilege_type FROM n, pg_catalog.aclexplode(n.acl) AS a), \
rel AS (SELECT w.*, c.oid AS reloid, c.relowner, \
    coalesce(c.relacl, pg_catalog.acldefault('r', c.relowner)) AS acl \
  FROM want w LEFT JOIN pg_catalog.pg_class c ON c.relname = w.tbl AND c.relkind = 'r' \
    AND c.relnamespace = (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = 'stair_files')) \
SELECT coalesce(min(problem), '') FROM ( \
  SELECT 'schema stair_files missing'::text AS problem WHERE NOT EXISTS (SELECT 1 FROM n) \
  UNION ALL SELECT 'schema stair_files owner' FROM n \
    WHERE pg_catalog.pg_get_userbyid(nspowner) <> $1::text \
  UNION ALL SELECT 'schema stair_files grant to PUBLIC' FROM sgrants WHERE grantee = 0 \
  UNION ALL SELECT 'schema stair_files grantee ' || pg_catalog.pg_get_userbyid(grantee) \
    FROM sgrants WHERE grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(grantee) NOT IN ($1::text, $2::text) \
  UNION ALL SELECT 'schema stair_files privileges of table api' FROM n \
    WHERE coalesce((SELECT string_agg(privilege_type, ',' ORDER BY privilege_type) FROM sgrants \
      WHERE grantee <> 0 AND pg_catalog.pg_get_userbyid(grantee) = $2::text), '') <> 'USAGE' \
  UNION ALL SELECT 'table ' || tbl || ' missing' FROM rel WHERE reloid IS NULL \
  UNION ALL SELECT 'table ' || tbl || ' owner' FROM rel \
    WHERE reloid IS NOT NULL AND pg_catalog.pg_get_userbyid(relowner) <> $1::text \
  UNION ALL SELECT 'table ' || tbl || ' columns' FROM rel WHERE reloid IS NOT NULL AND \
    (SELECT string_agg(a.attname || ' ' || pg_catalog.format_type(a.atttypid, a.atttypmod) \
       || CASE WHEN a.attcollation IN (0, 100) THEN '' ELSE ' collate ' \
            || (SELECT collname FROM pg_catalog.pg_collation WHERE oid = a.attcollation) END \
       || CASE WHEN a.attnotnull THEN ' not null' ELSE '' END, ', ' ORDER BY a.attnum) \
     FROM pg_catalog.pg_attribute a \
     WHERE a.attrelid = rel.reloid AND a.attnum > 0 AND NOT a.attisdropped) \
    IS DISTINCT FROM rel.cols \
  UNION ALL SELECT 'table ' || tbl || ' primary key' FROM rel WHERE reloid IS NOT NULL AND \
    coalesce((SELECT string_agg(a.attname, ',' ORDER BY k.ord) FROM pg_catalog.pg_index i \
     CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
     JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
     WHERE i.indrelid = rel.reloid AND i.indisprimary), '') <> rel.pk \
  UNION ALL SELECT 'table ' || tbl || ' check' FROM rel WHERE reloid IS NOT NULL AND \
    coalesce((SELECT string_agg(pg_catalog.pg_get_constraintdef(oid), ';' ORDER BY conname) \
     FROM pg_catalog.pg_constraint WHERE conrelid = rel.reloid AND contype = 'c'), '') \
    <> rel.chk \
  UNION ALL SELECT 'table ' || tbl || ' grant to PUBLIC' \
    FROM rel, pg_catalog.aclexplode(rel.acl) AS a WHERE reloid IS NOT NULL AND a.grantee = 0 \
  UNION ALL SELECT 'table ' || tbl || ' grantee ' || pg_catalog.pg_get_userbyid(a.grantee) \
    FROM rel, pg_catalog.aclexplode(rel.acl) AS a WHERE reloid IS NOT NULL AND a.grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(a.grantee) NOT IN ($1::text, $2::text) \
  UNION ALL SELECT 'table ' || tbl || ' privileges of table api' FROM rel \
    WHERE reloid IS NOT NULL AND coalesce((SELECT string_agg(a.privilege_type, ',' \
      ORDER BY a.privilege_type) FROM pg_catalog.aclexplode(rel.acl) AS a \
      WHERE a.grantee <> 0 AND pg_catalog.pg_get_userbyid(a.grantee) = $2::text), '') \
      <> 'INSERT,SELECT' \
  UNION ALL SELECT 'table ' || tbl || ' column privileges' FROM rel WHERE reloid IS NOT NULL AND \
    coalesce((SELECT string_agg(a.attname || ':' || x.privilege_type, ',' ORDER BY a.attname) \
     FROM pg_catalog.pg_attribute a, pg_catalog.aclexplode(a.attacl) AS x \
     WHERE a.attrelid = rel.reloid AND a.attacl IS NOT NULL \
       AND pg_catalog.pg_get_userbyid(x.grantee) = $2::text), '') <> rel.colpriv \
  UNION ALL SELECT 'table ' || tbl || ' column grantee' FROM rel WHERE reloid IS NOT NULL AND \
    EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a, pg_catalog.aclexplode(a.attacl) AS x \
     WHERE a.attrelid = rel.reloid AND a.attacl IS NOT NULL \
       AND (x.grantee = 0 OR pg_catalog.pg_get_userbyid(x.grantee) NOT IN ($1::text, $2::text))) \
  UNION ALL SELECT 'index ' || split_part(w.entry, '=', 1) FROM unnest($7::text[]) AS w(entry) \
    WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_indexes i \
      WHERE i.schemaname = 'stair_files' AND i.indexname = split_part(w.entry, '=', 1) \
        AND i.indexdef = substr(w.entry, length(split_part(w.entry, '=', 1)) + 2)) \
) AS p";

/// [`AUDIT_FILES`] bound: owner, grantees, table and column privileges, the column signatures,
/// the CHECKs and all three indexes by definition.
pub fn audit_files(roles: &OrgRoles) -> Statement {
    Statement::new(
        AUDIT_FILES.to_owned(),
        vec![
            text(&roles.owner),
            text(&roles.table_api),
            text(FILES_COLUMNS),
            text(UPLOADS_COLUMNS),
            text(FILES_CHECK),
            text(UPLOADS_CHECK),
            Param::TextArray(INDEXES.iter().map(|entry| (*entry).to_owned()).collect()),
        ],
    )
}
