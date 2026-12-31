// SPDX-License-Identifier: Apache-2.0
//! Org-database provisioning SQL (P12.24 § 1.1): renderers, audits, and [`PgProvision`].
//!
//! Every name is checked with `is_plain_identifier` before it is quoted into
//! text. Every audit returns exactly one text cell: empty when the object
//! matches, otherwise the first difference by name. Audits never repair.

use std::collections::BTreeMap;
use std::fmt;

use async_trait::async_trait;
use stair_log::{LogProvision, Partition, ProvisionError, StreamId, StreamInfo, StreamSpec};

use crate::ids::{ColumnName, ObjectName};
use crate::is_plain_identifier;
use crate::retry::RetryHint;
use crate::secret::Secret;
use crate::write::{LogicalType, WriteError};
use sha2::{Digest, Sha256};

use super::config::{PgConfig, PgSchema};
pub use super::function::{
    DefaultDdl, FunctionDdlSpec, ParamDdl, ReturnsDdl, Volatility, org_db_secret, org_tag,
    render_function_ddl, render_function_drops, render_function_inventory, render_function_schema,
    render_function_schema_grant, server_message,
};
use super::meta::{
    ADD_SEEDING, CREATE_KEY_FILE, CREATE_KEY_HEAD, CREATE_KEY_INDEX, CREATE_LETTER,
    CREATE_LOG_COUNTER, CREATE_LOG_ENTRY, CREATE_LOG_FILE, CREATE_LOG_PROGRESS, CREATE_LOG_STREAM,
    CREATE_PROGRESS, CREATE_RUN, CREATE_RUN_FINISHED, CREATE_RUN_OPEN, CREATE_SCHEDULE_SLOT,
    CREATE_SCHEMA, CREATE_TABLE_API_REQUEST, CREATE_TABLE_BINDING,
};
use super::session::PgSession;
use super::stmt::{Param, Statement};
use super::synced::SyncedRow;
use super::types::logical_to_ddl;

#[path = "files.rs"]
mod files;
pub use files::{FILES_SCHEMA, audit_files, observe_files, render_files};

const READER_GROUP: &str = "stair_table_reader";
const RECORD_ID: &str = "_record_id";
const LOG_STREAM_DROPPED: &str = "log stream dropped";
const LOG_STREAM_MISSING: &str = "log stream missing";

/// The owning role and the two operator-created `LOGIN` roles of one org.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrgRoles {
    /// The controller's owning role (`CREATEDB, CREATEROLE`, and `REPLICATION` where it creates a
    /// CDC relay role).
    pub owner: String,
    /// The sink writer's `LOGIN` role.
    pub writer: String,
    /// The Table API's `LOGIN` role.
    pub table_api: String,
}

/// A relation of the org database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgRelation {
    /// Schema holding the relation.
    pub schema: PgSchema,
    /// Relation name.
    pub table: ObjectName,
}

/// One column of a Lake or Operational relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDdl {
    /// Column name.
    pub name: ColumnName,
    /// Declared type.
    pub ty: LogicalType,
    /// Whether the column admits NULL (a key column never does).
    pub nullable: bool,
}

/// The primary key of a Lake or Operational relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyDdl {
    /// The listed columns, in order.
    Columns(Vec<ColumnName>),
    /// `_record_id varchar PRIMARY KEY`, first column.
    RecordId,
}

/// One `stair_meta.table_binding` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindingRow {
    /// The relation the table is stored in.
    pub relation: PgRelation,
    /// The table's `table_id` bytes.
    pub table_id: [u8; 16],
    /// Definition version the relation was built for.
    pub definition_version: i64,
    /// The Lake stream, absent for an Operational table.
    pub stream: Option<String>,
}

/// Step 1: the cell is `absent`, `unmarked` (no comment), `foreign` (another
/// comment or owner) or `ours`. Binds: database, owning role, marker.
pub const OBSERVE_DATABASE: &str = "\
SELECT coalesce(min(CASE \
  WHEN pg_catalog.shobj_description(oid, 'pg_database') IS NULL THEN 'unmarked' \
  WHEN pg_catalog.shobj_description(oid, 'pg_database') = $3::text \
   AND pg_catalog.pg_get_userbyid(datdba) = $2::text THEN 'ours' \
  ELSE 'foreign' END), 'absent') \
FROM pg_catalog.pg_database WHERE datname = $1::text";

/// `present` or `absent`. Binds: schema name.
pub const OBSERVE_SCHEMA: &str = "\
SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1::text) \
  THEN 'present' ELSE 'absent' END";

/// `present` or `absent`. No binds.
pub const OBSERVE_READER_GROUP: &str = "\
SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'stair_table_reader') \
  THEN 'present' ELSE 'absent' END";

/// Binds: database, owning role, writer, Table API role, marker, egress role (`''` when the org
/// has none; it may then hold nothing). The writer may also hold `TEMPORARY`: an org gets it with
/// its first synced table (P12.48), so it is accepted and never asked for. The project's app login,
/// the database's name and `_login`, may hold `CONNECT` (P13.13).
pub const AUDIT_DATABASE: &str = "\
WITH d AS (SELECT oid, datdba, \
    pg_catalog.shobj_description(oid, 'pg_database') AS comment, \
    coalesce(datacl, pg_catalog.acldefault('d', datdba)) AS acl \
  FROM pg_catalog.pg_database WHERE datname = $1::text), \
grants AS (SELECT a.grantee, a.privilege_type FROM d, pg_catalog.aclexplode(d.acl) AS a) \
SELECT coalesce(min(problem), '') FROM ( \
  SELECT 'database missing'::text AS problem WHERE NOT EXISTS (SELECT 1 FROM d) \
  UNION ALL SELECT 'database owner' FROM d \
    WHERE pg_catalog.pg_get_userbyid(d.datdba) <> $2::text \
  UNION ALL SELECT 'database marker' FROM d WHERE d.comment IS DISTINCT FROM $5::text \
  UNION ALL SELECT 'database grant to PUBLIC' FROM grants WHERE grantee = 0 \
  UNION ALL SELECT 'database grantee ' || pg_catalog.pg_get_userbyid(grantee) FROM grants \
    WHERE grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(grantee) \
        NOT IN ($2::text, $3::text, $4::text, $6::text, $1::text || '_login') \
  UNION ALL SELECT 'database privilege of ' || pg_catalog.pg_get_userbyid(grantee) FROM grants \
    WHERE pg_catalog.pg_get_userbyid(grantee) \
        IN ($3::text, $4::text, $6::text, $1::text || '_login') \
      AND privilege_type <> 'CONNECT' \
      AND NOT (privilege_type = 'TEMPORARY' AND pg_catalog.pg_get_userbyid(grantee) = $3::text) \
  UNION ALL SELECT 'database connect of ' || r FROM unnest(ARRAY[$3::text, $4::text]) AS r \
    WHERE NOT EXISTS (SELECT 1 FROM grants WHERE grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(grantee) = r AND privilege_type = 'CONNECT') \
) AS p";

/// Binds: writer, Table API role, owning role. The owning role's membership in the writer is
/// judged over all its rows, one per grantor: `ADMIN` held or a superuser owner, `INHERIT` on
/// none, `SET` on some (design OM1).
pub const AUDIT_ROLES: &str = "\
SELECT coalesce(min(problem), '') FROM ( \
  SELECT 'role ' || r AS problem FROM unnest(ARRAY[$1::text, $2::text]) AS r \
    WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = r AND rolcanlogin) \
  UNION ALL SELECT 'roles are equal' WHERE $1::text = $2::text \
  UNION ALL SELECT 'role stair_table_reader' WHERE NOT EXISTS ( \
    SELECT 1 FROM pg_catalog.pg_roles \
    WHERE rolname = 'stair_table_reader' AND NOT rolcanlogin) \
  UNION ALL SELECT 'membership of ' || $3::text || ' in ' || $1::text WHERE NOT EXISTS ( \
    SELECT 1 FROM pg_catalog.pg_auth_members m \
    WHERE m.roleid = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $1::text) \
      AND m.member = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $3::text)) \
  UNION ALL SELECT 'membership options of ' || $3::text || ' in ' || $1::text \
    FROM pg_catalog.pg_roles o \
    JOIN pg_catalog.pg_auth_members m ON m.member = o.oid \
      AND m.roleid = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $1::text) \
    WHERE o.rolname = $3::text \
    GROUP BY o.rolsuper \
    HAVING NOT (o.rolsuper OR bool_or(m.admin_option)) OR bool_or(m.inherit_option) \
      OR NOT bool_or(m.set_option) \
  UNION ALL SELECT 'membership of ' || $2::text || ' in stair_table_reader' WHERE NOT EXISTS ( \
    SELECT 1 FROM pg_catalog.pg_auth_members m \
    WHERE m.roleid = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = 'stair_table_reader') \
      AND m.member = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = $2::text)) \
) AS p";

/// The writer schema or `stair_meta`. Binds: schema, owning role, writer,
/// Table API role, the writer's exact privileges (`CREATE,USAGE` or `USAGE`), the egress role
/// (`''` when the org has none) and its exact privileges (`USAGE` on `stair_meta`, else `''`).
/// The Table API role holds exactly `USAGE`.
pub const AUDIT_SCHEMA: &str = "\
WITH n AS (SELECT nspowner, coalesce(nspacl, pg_catalog.acldefault('n', nspowner)) AS acl \
  FROM pg_catalog.pg_namespace WHERE nspname = $1::text), \
grants AS (SELECT a.grantee, a.privilege_type FROM n, pg_catalog.aclexplode(n.acl) AS a) \
SELECT coalesce(min(problem), '') FROM ( \
  SELECT 'schema ' || $1::text || ' missing' AS problem WHERE NOT EXISTS (SELECT 1 FROM n) \
  UNION ALL SELECT 'schema ' || $1::text || ' owner' FROM n \
    WHERE pg_catalog.pg_get_userbyid(nspowner) <> $2::text \
  UNION ALL SELECT 'schema ' || $1::text || ' grant to PUBLIC' FROM grants WHERE grantee = 0 \
  UNION ALL SELECT 'schema ' || $1::text || ' grantee ' || pg_catalog.pg_get_userbyid(grantee) \
    FROM grants WHERE grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(grantee) NOT IN ($2::text, $3::text, $4::text, $6::text) \
  UNION ALL SELECT 'schema ' || $1::text || ' privileges of ' || want.role \
    FROM (VALUES ($3::text, $5::text), ($4::text, 'USAGE'), ($6::text, $7::text)) \
      AS want(role, privs) \
    WHERE coalesce((SELECT string_agg(privilege_type, ',' ORDER BY privilege_type) FROM grants \
      WHERE grantee <> 0 AND pg_catalog.pg_get_userbyid(grantee) = want.role), '') <> want.privs \
) AS p";

/// The ten `stair_meta` tables of an org. Binds: owning role, writer,
/// Table API role, egress role (`''` when the org has none). With an egress role, `writer_progress`
/// has row security on and exactly the policies `sink_all` and `egress_own` (P12.36 PD7).
pub const AUDIT_META: &str = "\
WITH want(tbl, cols, pk, writer_privs, api_privs, egress_privs) AS (VALUES \
  ('writer_progress', \
   'writer text not null, stream text not null, partition integer not null, position bigint, \
epoch bigint not null, incarnation bigint not null, boundary bytea, boundary_instance bytea, \
boundary_ordinal bytea, updated_at timestamp with time zone not null, seeding boolean not null', \
   'writer,stream,partition', 'DELETE,INSERT,SELECT,UPDATE', '', 'INSERT,SELECT,UPDATE'), \
  ('dead_letter', \
   'writer text not null, stream text not null, partition integer not null, \
position bytea not null, tbl text not null, reason text not null, timestamp_ms bigint not null, \
key_kind text, key jsonb, key_raw bytea, value_kind text, value jsonb, value_raw bytea, \
held boolean not null, bytes bigint not null, created_at timestamp with time zone not null, field text', \
   'writer,stream,partition,position,tbl', 'INSERT', '', ''), \
  ('table_binding', \
   'table_id bytea not null, relation text not null, definition_version bigint not null, \
stream text, retired_at timestamp with time zone', \
   'table_id', 'SELECT', 'SELECT', 'SELECT'), \
  ('table_api_request', \
   'principal text not null, acting_for text not null, request_key text not null, \
request_hash bytea not null, result jsonb, created_at timestamp with time zone not null', \
   'principal,acting_for,request_key', '', 'INSERT,SELECT,UPDATE', ''), \
  ('lake_key_file', \
   'table_id bytea not null, file_id bigint not null, path text not null', \
   'table_id,file_id', 'DELETE,INSERT,SELECT,UPDATE', '', ''), \
  ('lake_key_index', \
   'table_id bytea not null, key bytea not null, file_id bigint not null, pos bigint not null', \
   'table_id,key', 'DELETE,INSERT,SELECT,UPDATE', '', ''), \
  ('lake_key_head', \
   'table_id bytea not null, snapshot_id bigint not null', \
   'table_id', 'DELETE,INSERT,SELECT,UPDATE', '', ''), \
  ('run', \
   'run_id uuid not null, kind text not null, name text not null, args jsonb, \
cause text not null, caused_by text, asked_by text, status text not null, attempts integer not null, \
due_at timestamp with time zone not null, next_attempt_at timestamp with time zone not null, \
views jsonb, error_code text, error_detail text, started_at timestamp with time zone, \
finished_at timestamp with time zone', \
   'run_id', 'DELETE,INSERT,SELECT,UPDATE', 'INSERT,SELECT,UPDATE', ''), \
  ('schedule_slot', \
   'kind text not null, name text not null, declaration text not null, \
last_slot timestamp with time zone, skipped bigint not null, positions jsonb not null, \
waiting_for text', \
   'kind,name', 'DELETE,INSERT,SELECT,UPDATE', 'SELECT', '')), \
rel AS (SELECT w.*, c.oid AS reloid, c.relowner, \
    coalesce(c.relacl, pg_catalog.acldefault('r', c.relowner)) AS acl \
  FROM want w LEFT JOIN pg_catalog.pg_class c ON c.relname = w.tbl AND c.relkind = 'r' \
    AND c.relnamespace = (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = 'stair_meta')) \
SELECT coalesce(min(problem), '') FROM ( \
  SELECT 'table ' || tbl || ' missing' AS problem FROM rel WHERE reloid IS NULL \
  UNION ALL SELECT 'table ' || tbl || ' owner' FROM rel \
    WHERE reloid IS NOT NULL AND pg_catalog.pg_get_userbyid(relowner) <> $1::text \
  UNION ALL SELECT 'table ' || tbl || ' columns' FROM rel WHERE reloid IS NOT NULL AND \
    (SELECT string_agg(a.attname || ' ' || pg_catalog.format_type(a.atttypid, a.atttypmod) \
       || CASE WHEN a.attnotnull THEN ' not null' ELSE '' END, ', ' ORDER BY a.attnum) \
     FROM pg_catalog.pg_attribute a \
     WHERE a.attrelid = rel.reloid AND a.attnum > 0 AND NOT a.attisdropped) \
    IS DISTINCT FROM rel.cols \
  UNION ALL SELECT 'table ' || tbl || ' primary key' FROM rel WHERE reloid IS NOT NULL AND \
    (SELECT string_agg(a.attname, ',' ORDER BY k.ord) FROM pg_catalog.pg_index i \
     CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
     JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
     WHERE i.indrelid = rel.reloid AND i.indisprimary) IS DISTINCT FROM rel.pk \
  UNION ALL SELECT 'table ' || tbl || ' grant to PUBLIC' \
    FROM rel, pg_catalog.aclexplode(rel.acl) AS a WHERE reloid IS NOT NULL AND a.grantee = 0 \
  UNION ALL SELECT 'table ' || tbl || ' grantee ' || pg_catalog.pg_get_userbyid(a.grantee) \
    FROM rel, pg_catalog.aclexplode(rel.acl) AS a WHERE reloid IS NOT NULL AND a.grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(a.grantee) NOT IN ($1::text, $2::text, $3::text, $4::text) \
  UNION ALL SELECT 'table ' || tbl || ' privileges of ' || g.role FROM rel \
    CROSS JOIN LATERAL (VALUES ($2::text, rel.writer_privs), ($3::text, rel.api_privs), \
      ($4::text, rel.egress_privs)) AS g(role, privs) \
    WHERE reloid IS NOT NULL AND g.role <> '' AND coalesce((SELECT string_agg(a.privilege_type, ',' \
      ORDER BY a.privilege_type) FROM pg_catalog.aclexplode(rel.acl) AS a \
      WHERE a.grantee <> 0 AND pg_catalog.pg_get_userbyid(a.grantee) = g.role), '') <> g.privs \
  UNION ALL SELECT 'table writer_progress row security' FROM rel \
    WHERE tbl = 'writer_progress' AND reloid IS NOT NULL AND (SELECT relrowsecurity \
      FROM pg_catalog.pg_class WHERE oid = rel.reloid) IS DISTINCT FROM ($4::text <> '') \
  UNION ALL SELECT 'table writer_progress policies' FROM rel \
    WHERE tbl = 'writer_progress' AND reloid IS NOT NULL AND coalesce((SELECT string_agg( \
      p.policyname || ':' || array_to_string(p.roles, ',') || ':' || p.cmd || ':' \
      || coalesce(p.qual, '') || ':' || coalesce(p.with_check, ''), ';' ORDER BY p.policyname) \
      FROM pg_catalog.pg_policies p \
      WHERE p.schemaname = 'stair_meta' AND p.tablename = 'writer_progress'), '') \
    <> CASE WHEN $4::text = '' THEN '' ELSE 'egress_own:' || $4::text \
      || ':ALL:(writer ~~ ''egress:%''::text):(writer ~~ ''egress:%''::text);sink_all:' \
      || $2::text || ':ALL:true:true' END \
) AS p";

pub(super) fn text(value: impl Into<String>) -> Param {
    Param::Text(Some(value.into()))
}

pub(super) fn refused(object: &'static str) -> WriteError {
    WriteError::classified(String::new(), RetryHint::Permanent, object, None)
}

/// `name` quoted, or a Permanent error naming `object`.
pub(super) fn ident(name: &str, object: &'static str) -> Result<String, WriteError> {
    if is_plain_identifier(name) {
        Ok(format!("\"{name}\""))
    } else {
        Err(refused(object))
    }
}

pub(super) fn literal(value: &str, object: &'static str) -> Result<String, WriteError> {
    // A backslash would escape the closing quote on a server with
    // standard_conforming_strings off, so it is refused, not escaped.
    if value.contains(['\0', '\\']) {
        return Err(refused(object));
    }
    Ok(format!("'{}'", value.replace('\'', "''")))
}

pub(super) fn plain(sql: String) -> Statement {
    Statement::new(sql, Vec::new())
}

/// The password a login role statement carries. `Debug` and `Display` name the case, never the
/// value (OS-7).
#[derive(Clone, Copy)]
pub enum LoginPassword<'a> {
    /// A SCRAM verifier: the default (P12.44 D3).
    Verifier(&'a str),
    /// The decrypted password, for a server that refuses verifiers (A2-D5).
    Plaintext(&'a Secret<String>),
}

impl LoginPassword<'_> {
    pub(super) fn value(&self) -> &str {
        match self {
            Self::Verifier(verifier) => verifier,
            Self::Plaintext(password) => password.expose(),
        }
    }
}

impl fmt::Debug for LoginPassword<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Verifier(_) => "Verifier(***)",
            Self::Plaintext(_) => "Plaintext(***)",
        })
    }
}

impl fmt::Display for LoginPassword<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

/// `CREATE ROLE` or, when `exists`, `ALTER ROLE` of a login role with `password`: the one place
/// a login role's password reaches SQL (P12.44 D3, A2-D5).
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first of `role` (not a plain identifier) and `password`
/// (holding a NUL or a backslash).
pub fn render_login_role(
    role: &str,
    password: LoginPassword<'_>,
    exists: bool,
) -> Result<Statement, WriteError> {
    let role = ident(role, "identifier: login role")?;
    let password = literal(password.value(), "identifier: login password")?;
    let head = if exists {
        format!("ALTER ROLE {role} WITH")
    } else {
        format!("CREATE ROLE {role}")
    };
    Ok(plain(format!("{head} LOGIN PASSWORD {password}")))
}

impl OrgRoles {
    /// The owning, writer and Table API roles as quoted identifiers, in that order.
    ///
    /// # Errors
    ///
    /// A Permanent [`WriteError`] naming the first role that is not a plain identifier.
    pub fn quoted(&self) -> Result<(String, String, String), WriteError> {
        Ok((
            ident(&self.owner, "identifier: owning role")?,
            ident(&self.writer, "identifier: writer role")?,
            ident(&self.table_api, "identifier: table api role")?,
        ))
    }
}

/// Step 1: `CREATE DATABASE`. Runs outside a transaction.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `db` is not a plain identifier.
pub fn render_org_database(db: &str) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "CREATE DATABASE {}",
        ident(db, "identifier: org database")?
    )))
}

/// [`render_org_database`] from `template0`, for a server whose `template1` takes connections
/// from roles that are not stair's: a session there makes `CREATE DATABASE` fail.
///
/// # Errors
///
/// As [`render_org_database`].
pub fn render_org_database_from_template0(db: &str) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "CREATE DATABASE {} TEMPLATE template0",
        ident(db, "identifier: org database")?
    )))
}

/// Step 1 (D11): the temporary name. Fixed, so it can only be a leftover.
pub const UNMARKED_DATABASE: &str = "stair_new_database";

/// `ALTER DATABASE ... RENAME TO`, outside a transaction.
///
/// # Errors
///
/// A Permanent [`WriteError`] when a name is not a plain identifier.
pub fn render_rename_database(from: &str, to: &str) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "ALTER DATABASE {} RENAME TO {}",
        ident(from, "identifier: org database")?,
        ident(to, "identifier: org database")?
    )))
}

// Own role only: another role can copy the name, and ending its session would fail.
const END_OLDER_SESSIONS: &str = "\
SELECT pg_catalog.pg_terminate_backend(pid, 5000)::text FROM pg_catalog.pg_stat_activity \
WHERE usename = session_user AND pid <> pg_catalog.pg_backend_pid() \
AND CASE WHEN application_name ~ '^stair-controller/[0-9a-f]+/[0-9]{1,18}$' \
THEN pg_catalog.split_part(application_name, '/', 2) = $1 \
AND pg_catalog.split_part(application_name, '/', 3)::bigint < $2 ELSE false END";

/// Ends every session of `instance` with an epoch below `epoch` and waits up to 5 s for each.
/// One row for each: `true` when it is gone.
pub fn render_end_older_sessions(instance: &str, epoch: i64) -> Statement {
    Statement::new(
        END_OLDER_SESSIONS.to_owned(),
        vec![Param::Text(Some(instance.to_owned())), Param::BigInt(epoch)],
    )
}

/// `DROP DATABASE` outside a transaction. `IF EXISTS` so a second destroy
/// still succeeds. `WITH (FORCE)` disconnects sessions in that database.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `db` is not a plain identifier.
pub fn render_drop_database(db: &str) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "DROP DATABASE IF EXISTS {} WITH (FORCE)",
        ident(db, "identifier: org database")?
    )))
}

/// Step 1: `COMMENT ON DATABASE`, the marker PD-RW12 reads back.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `db` is not a plain identifier.
pub fn render_org_marker(db: &str, marker: &str) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "COMMENT ON DATABASE {} IS {}",
        ident(db, "identifier: org database")?,
        literal(marker, "identifier: org marker")?
    )))
}

/// Step 2: `CREATE ROLE stair_table_reader NOLOGIN`.
pub fn render_reader_group() -> Statement {
    plain(format!("CREATE ROLE {READER_GROUP} NOLOGIN"))
}

/// The grants [`render_org_grants`] gives the writer, for a writer created again on an org
/// that already has its writer schema.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_writer_grants(
    db: &str,
    writer_schema: &PgSchema,
    writer: &str,
) -> Result<Vec<Statement>, WriteError> {
    let db = ident(db, "identifier: org database")?;
    let schema = ident(writer_schema.as_str(), "identifier: writer schema")?;
    let writer = ident(writer, "identifier: writer role")?;
    Ok(vec![
        plain(format!("GRANT CONNECT ON DATABASE {db} TO {writer}")),
        plain(format!(
            "GRANT USAGE, CREATE ON SCHEMA {schema} TO {writer}"
        )),
    ])
}

/// [`render_writer_grants`] for the Table API role.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_table_api_grants(
    db: &str,
    writer_schema: &PgSchema,
    table_api: &str,
) -> Result<Vec<Statement>, WriteError> {
    let db = ident(db, "identifier: org database")?;
    let schema = ident(writer_schema.as_str(), "identifier: writer schema")?;
    let table_api = ident(table_api, "identifier: table api role")?;
    Ok(vec![
        plain(format!("GRANT CONNECT ON DATABASE {db} TO {table_api}")),
        plain(format!("GRANT {READER_GROUP} TO {table_api}")),
        plain(format!("GRANT USAGE ON SCHEMA {schema} TO {table_api}")),
    ])
}

/// Step 2, one transaction: database privileges, reader membership, the
/// writer schema and its two grants.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_org_grants(
    db: &str,
    writer_schema: &PgSchema,
    roles: &OrgRoles,
) -> Result<Vec<Statement>, WriteError> {
    let db = ident(db, "identifier: org database")?;
    let schema = ident(writer_schema.as_str(), "identifier: writer schema")?;
    let (_, writer, table_api) = roles.quoted()?;
    Ok([
        format!("REVOKE CONNECT, TEMPORARY, CREATE ON DATABASE {db} FROM PUBLIC"),
        format!("GRANT CONNECT ON DATABASE {db} TO {writer}, {table_api}"),
        format!("GRANT {READER_GROUP} TO {table_api}"),
        format!("CREATE SCHEMA {schema}"),
        format!("GRANT USAGE, CREATE ON SCHEMA {schema} TO {writer}"),
        format!("GRANT USAGE ON SCHEMA {schema} TO {table_api}"),
    ]
    .into_iter()
    .map(plain)
    .collect())
}

/// Steps 3 and 4, in the caller's transaction. Never calls
/// `ensure_table_api_request`, which commits on its own.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first role that is not a plain identifier.
pub fn render_meta(roles: &OrgRoles) -> Result<Vec<Statement>, WriteError> {
    let (_, writer, table_api) = roles.quoted()?;
    let mut sql = vec![
        CREATE_SCHEMA.to_owned(),
        CREATE_PROGRESS.to_owned(),
        ADD_SEEDING.to_owned(),
        CREATE_LETTER.to_owned(),
        CREATE_TABLE_BINDING.to_owned(),
        CREATE_TABLE_API_REQUEST.to_owned(),
        CREATE_LOG_STREAM.to_owned(),
        CREATE_LOG_COUNTER.to_owned(),
        CREATE_LOG_FILE.to_owned(),
        CREATE_LOG_ENTRY.to_owned(),
        CREATE_LOG_PROGRESS.to_owned(),
        CREATE_KEY_FILE.to_owned(),
        CREATE_KEY_INDEX.to_owned(),
        CREATE_KEY_HEAD.to_owned(),
        CREATE_RUN.to_owned(),
        CREATE_RUN_OPEN.to_owned(),
        CREATE_RUN_FINISHED.to_owned(),
        CREATE_SCHEDULE_SLOT.to_owned(),
    ];
    sql.extend([
        format!("GRANT USAGE ON SCHEMA stair_meta TO {writer}, {table_api}"),
        format!("GRANT SELECT, INSERT, UPDATE, DELETE ON stair_meta.writer_progress TO {writer}"),
        format!("GRANT INSERT ON stair_meta.dead_letter TO {writer}"),
        format!("GRANT SELECT ON stair_meta.table_binding TO {writer}, {table_api}"),
        format!("GRANT SELECT, INSERT, UPDATE ON stair_meta.table_api_request TO {table_api}"),
        format!("GRANT SELECT ON stair_meta.log_stream TO {table_api}"),
        format!(
            "GRANT SELECT, INSERT, UPDATE ON stair_meta.log_counter, stair_meta.log_entry, \
             stair_meta.log_file TO {table_api}"
        ),
        format!(
            "GRANT SELECT ON stair_meta.log_stream, stair_meta.log_counter, \
             stair_meta.log_entry, stair_meta.log_file, stair_meta.log_progress TO {writer}"
        ),
        format!("GRANT INSERT, UPDATE ON stair_meta.log_progress TO {writer}"),
        // The Table API role gets nothing: only the writer reads or writes the key index.
        format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON stair_meta.lake_key_file, \
             stair_meta.lake_key_index, stair_meta.lake_key_head TO {writer}"
        ),
        format!(
            "GRANT UPDATE, DELETE ON stair_meta.log_counter, stair_meta.log_entry, \
             stair_meta.log_file TO {writer}"
        ),
        // Drain (PG-L2) inserts the file row of the segment it moves entries into.
        format!("GRANT INSERT ON stair_meta.log_file TO {writer}"),
        // The worker appends a Lake execution log (P21.1 B-3).
        format!("GRANT INSERT ON stair_meta.log_entry TO {writer}"),
        // P12.46 SA4: the writer runs the clock and the lanes; the Table API role runs functions
        // and serves the run routes, so it never writes a slot.
        format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON stair_meta.run, stair_meta.schedule_slot \
             TO {writer}"
        ),
        format!("GRANT SELECT, INSERT, UPDATE ON stair_meta.run TO {table_api}"),
        format!("GRANT SELECT ON stair_meta.schedule_slot TO {table_api}"),
    ]);
    let mut sql: Vec<Statement> = sql.into_iter().map(plain).collect();
    sql.extend(super::app_login::render_saved_row(&roles.writer)?);
    Ok(sql)
}

/// Step 2 addition: the egress `LOGIN` role (owning nothing) and its `CONNECT` on the org
/// database. `password` is the value the controller derives (P12.36 A-EG3).
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier, or a password
/// holding a NUL or a backslash.
pub fn render_egress_role(
    db: &str,
    egress: &str,
    password: LoginPassword<'_>,
) -> Result<Vec<Statement>, WriteError> {
    let create = render_login_role(egress, password, false)?;
    let egress = ident(egress, "identifier: egress role")?;
    let db = ident(db, "identifier: org database")?;
    Ok(vec![
        create,
        plain(format!("GRANT CONNECT ON DATABASE {db} TO {egress}")),
    ])
}

/// An existing egress role: set its password.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier, or a password
/// holding a NUL or a backslash.
pub fn render_egress_alter(
    egress: &str,
    password: LoginPassword<'_>,
) -> Result<Statement, WriteError> {
    render_login_role(egress, password, true)
}

/// Step 3 addition, in the caller's transaction after [`render_meta`]: the egress role's grants,
/// the two policies, then row security on `writer_progress` (P12.36 PD7). The policies come
/// first, so the writer role is never without one while row security is on. The owner bypasses
/// row security.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first role that is not a plain identifier.
pub fn render_egress_meta(roles: &OrgRoles, egress: &str) -> Result<Vec<Statement>, WriteError> {
    let (_, writer, _) = roles.quoted()?;
    let egress = ident(egress, "identifier: egress role")?;
    Ok([
        format!("GRANT USAGE ON SCHEMA stair_meta TO {egress}"),
        format!("GRANT SELECT ON stair_meta.table_binding TO {egress}"),
        format!("GRANT SELECT, INSERT, UPDATE ON stair_meta.writer_progress TO {egress}"),
        "DROP POLICY IF EXISTS sink_all ON stair_meta.writer_progress".to_owned(),
        format!(
            "CREATE POLICY sink_all ON stair_meta.writer_progress TO {writer} \
             USING (true) WITH CHECK (true)"
        ),
        "DROP POLICY IF EXISTS egress_own ON stair_meta.writer_progress".to_owned(),
        format!(
            "CREATE POLICY egress_own ON stair_meta.writer_progress TO {egress} \
             USING (writer LIKE 'egress:%') WITH CHECK (writer LIKE 'egress:%')"
        ),
        "ALTER TABLE stair_meta.writer_progress ENABLE ROW LEVEL SECURITY".to_owned(),
    ]
    .into_iter()
    .map(plain)
    .collect())
}

/// `absent`, `ours` (a plain `LOGIN` role) or `foreign`. Binds: role name.
pub const OBSERVE_EGRESS_ROLE: &str = "\
SELECT coalesce(min(CASE WHEN r.rolcanlogin AND NOT r.rolsuper AND NOT r.rolreplication \
THEN 'ours' ELSE 'foreign' END), 'absent') FROM pg_catalog.pg_roles r WHERE r.rolname = $1::text";

/// [`OBSERVE_EGRESS_ROLE`] bound.
pub fn observe_egress_role(egress: &str) -> Statement {
    Statement::new(OBSERVE_EGRESS_ROLE.to_owned(), vec![text(egress)])
}

/// A Lake stream on the `pg` backend, in the caller's transaction: the stream
/// row with a Postgres-minted instance, then its one partition counter. Both
/// are `ON CONFLICT DO NOTHING`, so a repeat keeps the instance (D-PG5).
///
/// # Errors
///
/// A Permanent [`WriteError`] when `stream` is empty.
pub fn render_log_stream(stream: &str) -> Result<Vec<Statement>, WriteError> {
    if stream.is_empty() {
        return Err(refused("identifier: log stream"));
    }
    Ok(vec![
        Statement::new(
            "INSERT INTO stair_meta.log_stream (stream, instance) \
             VALUES ($1::text, uuid_send(gen_random_uuid())) ON CONFLICT DO NOTHING"
                .to_owned(),
            vec![text(stream)],
        ),
        Statement::new(
            "INSERT INTO stair_meta.log_counter (stream, partition, next_seq, start_seq, \
             inline_bytes) VALUES ($1::text, 0, 0, 0, 0) ON CONFLICT DO NOTHING"
                .to_owned(),
            vec![text(stream)],
        ),
    ])
}

/// The read-back after [`render_log_stream`]: `'dropped'` when the stream row
/// holds a tombstone, `'live'` when it does not, `''` when it is absent.
pub fn observe_log_stream(stream: &str) -> Statement {
    Statement::new(
        "SELECT coalesce(min(CASE WHEN dropped_at IS NULL THEN 'live' ELSE 'dropped' END), '') \
         FROM stair_meta.log_stream WHERE stream = $1::text"
            .to_owned(),
        vec![text(stream)],
    )
}

/// `LogProvision` for one org database. The controller builds this per apply.
pub struct PgProvision {
    database: PgConfig,
}

impl PgProvision {
    /// One org database. Opens no session.
    #[must_use]
    pub fn new(database: PgConfig) -> Self {
        Self { database }
    }
}

fn live_info() -> StreamInfo {
    StreamInfo {
        partitions: vec![Partition::new(0)],
    }
}

fn info_of(state: &str) -> Result<StreamInfo, ProvisionError> {
    match state {
        "live" => Ok(live_info()),
        "dropped" => Err(ProvisionError::Refused(LOG_STREAM_DROPPED.to_owned())),
        _ => Err(ProvisionError::Unavailable(LOG_STREAM_MISSING.to_owned())),
    }
}

fn described(state: &str) -> Result<Option<StreamInfo>, ProvisionError> {
    match state {
        "live" => Ok(Some(live_info())),
        "" | "dropped" => Ok(None),
        _ => Err(ProvisionError::Unavailable(LOG_STREAM_MISSING.to_owned())),
    }
}

fn from_write(err: WriteError) -> ProvisionError {
    match err.retry_hint() {
        RetryHint::Retryable => ProvisionError::Unavailable(err.redacted_message().to_owned()),
        RetryHint::Permanent => ProvisionError::Refused(err.redacted_message().to_owned()),
    }
}

async fn observed(session: &mut PgSession, stream: &str) -> Result<String, ProvisionError> {
    let row = session
        .query_row_text(&observe_log_stream(stream))
        .await
        .map_err(from_write)?;
    Ok(row.into_iter().next().flatten().unwrap_or_default())
}

async fn insert_stream(
    session: &mut PgSession,
    stream: &str,
) -> Result<StreamInfo, ProvisionError> {
    for stmt in render_log_stream(stream).map_err(from_write)? {
        session.execute_statement(&stmt).await.map_err(from_write)?;
    }
    let state = observed(session, stream).await?;
    info_of(&state)
}

#[async_trait]
impl LogProvision for PgProvision {
    async fn ensure(
        &self,
        stream: &StreamId,
        _spec: &StreamSpec,
    ) -> Result<StreamInfo, ProvisionError> {
        let mut session = self.database.connect().await.map_err(from_write)?;
        if let Err(err) = session.begin().await {
            session.close().await;
            return Err(from_write(err));
        }
        match insert_stream(&mut session, stream.as_str()).await {
            Ok(info) => {
                if let Err(err) = session.commit().await {
                    session.close().await;
                    return Err(from_write(err));
                }
                session.close().await;
                Ok(info)
            }
            Err(err) => {
                let _ = session.rollback().await;
                session.close().await;
                Err(err)
            }
        }
    }

    async fn describe(&self, stream: &StreamId) -> Result<Option<StreamInfo>, ProvisionError> {
        let mut session = self.database.connect().await.map_err(from_write)?;
        let state = observed(&mut session, stream.as_str()).await;
        session.close().await;
        described(&state?)
    }
}

pub(super) fn qualified(rel: &PgRelation) -> Result<String, WriteError> {
    Ok(format!(
        "{}.{}",
        ident(rel.schema.as_str(), "identifier: writer schema")?,
        ident(rel.table.as_str(), "identifier: lake relation")?
    ))
}

fn column_names(key: &KeyDdl) -> Vec<&ColumnName> {
    match key {
        KeyDdl::Columns(columns) => columns.iter().collect(),
        KeyDdl::RecordId => Vec::new(),
    }
}

/// The column and primary-key clauses of a `CREATE TABLE`.
fn column_defs(cols: &[ColumnDdl], key: &KeyDdl) -> Result<Vec<String>, WriteError> {
    let mut defs = Vec::with_capacity(cols.len() + 1);
    if matches!(key, KeyDdl::RecordId) {
        defs.push(format!("{RECORD_ID} varchar PRIMARY KEY"));
    }
    for col in cols {
        let name = ident(col.name.as_str(), "identifier: column")?;
        let not_null = if col.nullable { "" } else { " NOT NULL" };
        defs.push(format!("{name} {}{not_null}", logical_to_ddl(col.ty)));
    }
    if let KeyDdl::Columns(columns) = key
        && !columns.is_empty()
    {
        let names = columns
            .iter()
            .map(|c| ident(c.as_str(), "identifier: key column"))
            .collect::<Result<Vec<_>, _>>()?;
        defs.push(format!("PRIMARY KEY ({})", names.join(", ")));
    }
    Ok(defs)
}

/// D-RW28: one `ALTER TABLE … ADD COLUMN` per appended column, in one statement.
/// Every column must be nullable, so existing rows read `NULL`.
///
/// # Errors
///
/// A Permanent [`WriteError`] for a `NOT NULL` column, an empty list or a name that
/// is not a plain identifier.
pub fn render_add_columns(rel: &PgRelation, cols: &[ColumnDdl]) -> Result<Statement, WriteError> {
    if cols.is_empty() || cols.iter().any(|col| !col.nullable) {
        return Err(refused("additive columns must be nullable"));
    }
    let target = qualified(rel)?;
    let adds = cols
        .iter()
        .map(|col| {
            let name = ident(col.name.as_str(), "identifier: column")?;
            Ok(format!("ADD COLUMN {name} {}", logical_to_ddl(col.ty)))
        })
        .collect::<Result<Vec<_>, WriteError>>()?;
    Ok(plain(format!("ALTER TABLE {target} {}", adds.join(", "))))
}

/// The value one `WHERE column = value` conjunct of an index compares against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexValue {
    /// A text literal.
    Text(String),
    /// An integer literal.
    Integer(i64),
    /// `true` or `false`.
    Boolean(bool),
}

/// One index of an Operational relation (P14.2 PD4): the indexed columns and the equality
/// conjuncts of a partial index. Column names are checked when rendered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDdl {
    /// Indexed columns, in order.
    pub columns: Vec<String>,
    /// `column = value` conjuncts. Empty for a full index.
    pub predicate: BTreeMap<String, IndexValue>,
}

impl IndexDdl {
    /// `ix_` plus the first 16 hex digits of SHA-256 over the entry, each name and text
    /// length-prefixed so two entries never share a byte string.
    fn name(&self) -> String {
        let columns = self
            .columns
            .iter()
            .map(|column| format!("c{}:{column}", column.len()));
        let conjuncts = self.predicate.iter().map(|(column, value)| {
            let value = match value {
                IndexValue::Text(text) => format!("t{}:{text}", text.len()),
                IndexValue::Integer(number) => format!("i{number}"),
                IndexValue::Boolean(flag) => format!("b{flag}"),
            };
            format!("w{}:{column}={value}", column.len())
        });
        let canonical: Vec<String> = columns.chain(conjuncts).collect();
        let digest = Sha256::digest(canonical.join(";").as_bytes());
        let hex: String = digest
            .iter()
            .take(8)
            .map(|byte| format!("{byte:02x}"))
            .collect();
        format!("ix_{hex}")
    }
}

/// PD4 / U-1, Operational relations: one `CREATE INDEX IF NOT EXISTS` per entry, in step 5's
/// transaction. It adds and never drops: an entry left out of a later apply keeps its index.
/// The controller tells which index a statement makes by how it begins,
/// `CREATE INDEX IF NOT EXISTS "<name>" ON `, and leaves out the ones that are there
/// (P12.48 ST14), so keep that form.
///
/// # Errors
///
/// A Permanent [`WriteError`] for a name that is not a plain identifier, a text value holding
/// NUL or a backslash, or an entry with no columns.
pub fn render_indexes(
    rel: &PgRelation,
    indexes: &[IndexDdl],
) -> Result<Vec<Statement>, WriteError> {
    let target = qualified(rel)?;
    indexes
        .iter()
        .map(|index| {
            if index.columns.is_empty() {
                return Err(refused("index: no columns"));
            }
            let columns = index
                .columns
                .iter()
                .map(|column| ident(column, "identifier: index column"))
                .collect::<Result<Vec<_>, _>>()?
                .join(", ");
            let conjuncts = index
                .predicate
                .iter()
                .map(|(column, value)| {
                    let value = match value {
                        IndexValue::Text(text) => literal(text, "index predicate text")?,
                        IndexValue::Integer(number) => number.to_string(),
                        IndexValue::Boolean(flag) => flag.to_string(),
                    };
                    Ok(format!(
                        "{} = {value}",
                        ident(column, "identifier: index column")?
                    ))
                })
                .collect::<Result<Vec<_>, WriteError>>()?;
            let filter = if conjuncts.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", conjuncts.join(" AND "))
            };
            Ok(plain(format!(
                "CREATE INDEX IF NOT EXISTS \"{}\" ON {target} ({columns}){filter}",
                index.name()
            )))
        })
        .collect()
}

/// D-RW28, Lake relations: the writer owns the relation and the owning role holds the
/// membership with `SET TRUE, INHERIT FALSE` (D-RW13), so the `ADD COLUMN` runs under
/// `SET LOCAL ROLE` for this transaction only.
///
/// # Errors
///
/// A Permanent [`WriteError`] when the writer role is not a plain identifier.
pub fn render_set_writer_role(roles: &OrgRoles) -> Result<Statement, WriteError> {
    let (_, writer, _) = roles.quoted()?;
    Ok(plain(format!("SET LOCAL ROLE {writer}")))
}

/// Ends [`render_set_writer_role`] before the audit runs as the owning role.
#[must_use]
pub fn render_reset_role() -> Statement {
    plain("RESET ROLE".to_owned())
}

/// The number of live columns of a relation, as text. Binds: schema, table.
pub const OBSERVE_COLUMN_COUNT: &str = "\
SELECT count(*)::text FROM pg_catalog.pg_attribute a \
JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
WHERE n.nspname = $1::text AND c.relname = $2::text AND c.relkind = 'r' \
AND a.attnum > 0 AND NOT a.attisdropped";

/// [`OBSERVE_COLUMN_COUNT`] bound.
#[must_use]
pub fn observe_column_count(rel: &PgRelation) -> Statement {
    Statement::new(
        OBSERVE_COLUMN_COUNT.to_owned(),
        vec![text(rel.schema.as_str()), text(rel.table.as_str())],
    )
}

/// D-RW28: raises a live binding's `definition_version`. A retired binding is untouched.
#[must_use]
pub fn render_binding_version(table_id: &[u8; 16], definition_version: i64) -> Statement {
    let hex: String = table_id.iter().map(|byte| format!("{byte:02x}")).collect();
    Statement::new(
        "UPDATE stair_meta.table_binding SET definition_version = $2::text::bigint \
         WHERE table_id = decode($1::text, 'hex') AND retired_at IS NULL"
            .to_owned(),
        vec![text(hex), text(definition_version.to_string())],
    )
}

/// Steps 5 and 6: one `table_binding` row.
///
/// # Errors
///
/// A Permanent [`WriteError`] when the relation names are not plain identifiers.
pub fn render_binding_insert(row: &BindingRow) -> Result<Statement, WriteError> {
    qualified(&row.relation)?;
    let lr_hex: String = row
        .table_id
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(Statement::new(
        "INSERT INTO stair_meta.table_binding (table_id, relation, definition_version, stream) \
         VALUES (decode($1::text, 'hex'), $2::text, $3::text::bigint, $4::text)"
            .to_owned(),
        vec![
            text(lr_hex),
            text(format!(
                "{}.{}",
                row.relation.schema,
                row.relation.table.as_str()
            )),
            text(row.definition_version.to_string()),
            Param::Text(row.stream.clone()),
        ],
    ))
}

/// The retirement cut (PA-RC8, PA-RC9), run in one transaction after the
/// `stair_meta` lock: mark the binding retired and move the fence of every
/// `writer_progress` row of its stream, and tombstone the bound `PgLog` stream
/// (A-PG6). A missing or already retired binding
/// marks nothing, so the fence moves once. Binds the `table_id` as hex.
pub fn render_binding_retire(table_id: [u8; 16]) -> Vec<Statement> {
    let hex: String = table_id.iter().map(|byte| format!("{byte:02x}")).collect();
    vec![
        Statement::new(super::progress::ADVISORY.to_owned(), Vec::new()),
        Statement::new(
            "WITH marked AS (UPDATE stair_meta.table_binding SET retired_at = now() \
             WHERE table_id = decode($1::text, 'hex') AND retired_at IS NULL RETURNING stream), \
             tombstoned AS (UPDATE stair_meta.log_stream SET dropped_at = now() \
             WHERE stream IN (SELECT stream FROM marked) AND dropped_at IS NULL) \
             UPDATE stair_meta.writer_progress SET incarnation = incarnation + 1, \
             updated_at = now() WHERE stream IN (SELECT stream FROM marked)"
                .to_owned(),
            vec![text(hex)],
        ),
    ]
}

/// Drops the org-database relation named by a binding. `IF EXISTS` so a retry
/// after the relation is already gone still reaches the binding delete.
///
/// # Errors
///
/// A Permanent [`WriteError`] when a name is not a plain identifier.
pub fn render_relation_drop(rel: &PgRelation) -> Result<Statement, WriteError> {
    let target = qualified(rel)?;
    Ok(plain(format!("DROP TABLE IF EXISTS {target}")))
}

/// Deletes the key index rows of one table, in the order the foreign key allows: index,
/// head, then interned files. Binds the `table_id` as hex.
#[must_use]
pub fn render_key_index_purge(table_id: [u8; 16]) -> Vec<Statement> {
    let hex: String = table_id.iter().map(|byte| format!("{byte:02x}")).collect();
    ["lake_key_index", "lake_key_head", "lake_key_file"]
        .into_iter()
        .map(|table| {
            Statement::new(
                format!("DELETE FROM stair_meta.{table} WHERE table_id = decode($1::text, 'hex')"),
                vec![text(hex.clone())],
            )
        })
        .collect()
}

/// Deletes one `table_binding` row. Binds the `table_id` as hex.
#[must_use]
pub fn render_binding_delete(table_id: [u8; 16]) -> Statement {
    let hex: String = table_id.iter().map(|byte| format!("{byte:02x}")).collect();
    Statement::new(
        "DELETE FROM stair_meta.table_binding WHERE table_id = decode($1::text, 'hex')".to_owned(),
        vec![text(hex)],
    )
}

/// Step 6: the table's `table_binding` row as `relation|stream`, or `''` when
/// absent. Binds: the `table_id` as hex.
pub const OBSERVE_BINDING: &str = "\
SELECT coalesce(min(relation || '|' || coalesce(stream, '')), '') \
FROM stair_meta.table_binding WHERE table_id = decode($1::text, 'hex')";

/// [`OBSERVE_BINDING`] bound.
pub fn observe_binding(table_id: &[u8; 16]) -> Statement {
    let hex: String = table_id.iter().map(|byte| format!("{byte:02x}")).collect();
    Statement::new(OBSERVE_BINDING.to_owned(), vec![text(hex)])
}

/// PA-RC10: `'retired'` when the table's binding row holds a retirement cut,
/// else `''`. Binds: the `table_id` as hex.
pub const OBSERVE_BINDING_RETIRED: &str = "\
SELECT coalesce(min(CASE WHEN retired_at IS NULL THEN '' ELSE 'retired' END), '') \
FROM stair_meta.table_binding WHERE table_id = decode($1::text, 'hex')";

/// [`OBSERVE_BINDING_RETIRED`] bound.
pub fn observe_binding_retired(table_id: &[u8; 16]) -> Statement {
    let hex: String = table_id.iter().map(|byte| format!("{byte:02x}")).collect();
    Statement::new(OBSERVE_BINDING_RETIRED.to_owned(), vec![text(hex)])
}

/// [`OBSERVE_DATABASE`] bound.
pub fn observe_database(db: &str, owner: &str, marker: &str) -> Statement {
    Statement::new(
        OBSERVE_DATABASE.to_owned(),
        vec![text(db), text(owner), text(marker)],
    )
}

/// [`OBSERVE_SCHEMA`] bound.
pub fn observe_schema(schema: &str) -> Statement {
    Statement::new(OBSERVE_SCHEMA.to_owned(), vec![text(schema)])
}

/// [`OBSERVE_READER_GROUP`].
pub fn observe_reader_group() -> Statement {
    plain(OBSERVE_READER_GROUP.to_owned())
}

/// [`AUDIT_DATABASE`] bound. `egress` is the org's egress role, when it has one.
pub fn audit_database(db: &str, roles: &OrgRoles, marker: &str, egress: Option<&str>) -> Statement {
    Statement::new(
        AUDIT_DATABASE.to_owned(),
        vec![
            text(db),
            text(&roles.owner),
            text(&roles.writer),
            text(&roles.table_api),
            text(marker),
            text(egress.unwrap_or_default()),
        ],
    )
}

/// [`AUDIT_ROLES`] bound.
pub fn audit_roles(roles: &OrgRoles) -> Statement {
    Statement::new(
        AUDIT_ROLES.to_owned(),
        vec![
            text(&roles.writer),
            text(&roles.table_api),
            text(&roles.owner),
        ],
    )
}

/// [`AUDIT_SCHEMA`] bound; `writer_creates` is whether the writer holds `CREATE`
/// (the writer schema) or only `USAGE` (`stair_meta`). The egress role, when the org has one,
/// holds `USAGE` on `stair_meta` and nothing on the writer schema.
pub fn audit_schema(
    schema: &str,
    roles: &OrgRoles,
    writer_creates: bool,
    egress: Option<&str>,
) -> Statement {
    let writer_privileges = if writer_creates {
        "CREATE,USAGE"
    } else {
        "USAGE"
    };
    let egress_privileges = if !writer_creates && egress.is_some() {
        "USAGE"
    } else {
        ""
    };
    Statement::new(
        AUDIT_SCHEMA.to_owned(),
        vec![
            text(schema),
            text(&roles.owner),
            text(&roles.writer),
            text(&roles.table_api),
            text(writer_privileges),
            text(egress.unwrap_or_default()),
            text(egress_privileges),
        ],
    )
}

/// [`AUDIT_META`] bound.
pub fn audit_meta(roles: &OrgRoles, egress: Option<&str>) -> Statement {
    Statement::new(
        AUDIT_META.to_owned(),
        vec![
            text(&roles.owner),
            text(&roles.writer),
            text(&roles.table_api),
            text(egress.unwrap_or_default()),
        ],
    )
}

fn catalog_type(ty: LogicalType) -> &'static str {
    match ty {
        LogicalType::Integer => "integer",
        LogicalType::BigInt => "bigint",
        LogicalType::DoublePrecision => "double precision",
        LogicalType::Boolean => "boolean",
        LogicalType::Timestamp => "timestamp without time zone",
        LogicalType::Timestamptz => "timestamp with time zone",
        LogicalType::Varchar => "character varying",
        LogicalType::Text => "text",
        LogicalType::Bytea => "bytea",
        LogicalType::Jsonb => "jsonb",
    }
}

/// The catalog column signature and primary key that [`column_defs`] builds.
fn catalog_signature(cols: &[ColumnDdl], key: &KeyDdl) -> (String, String) {
    let key_names = column_names(key);
    let mut signature: Vec<String> = Vec::with_capacity(cols.len() + 1);
    if matches!(key, KeyDdl::RecordId) {
        signature.push(format!("{RECORD_ID} character varying not null"));
    }
    for col in cols {
        let not_null = !col.nullable || key_names.contains(&&col.name);
        signature.push(format!(
            "{} {}{}",
            col.name.as_str(),
            catalog_type(col.ty),
            if not_null { " not null" } else { "" }
        ));
    }
    let primary_key = match key {
        KeyDdl::RecordId => RECORD_ID.to_owned(),
        KeyDdl::Columns(columns) => columns
            .iter()
            .map(ColumnName::as_str)
            .collect::<Vec<_>>()
            .join(","),
    };
    (signature.join(", "), primary_key)
}

/// Step 5: the relation, the revoke from `PUBLIC`, the Table API role's row DML and its
/// `USAGE` on the relation's schema. The owner stays the caller; there is no handoff
/// (D-CT37, D-CT51).
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_operational_relation(
    rel: &PgRelation,
    cols: &[ColumnDdl],
    key: &[ColumnName],
    roles: &OrgRoles,
) -> Result<Vec<Statement>, WriteError> {
    let target = qualified(rel)?;
    let schema = ident(rel.schema.as_str(), "identifier: operational schema")?;
    let (_, _, table_api) = roles.quoted()?;
    let defs = column_defs(cols, &KeyDdl::Columns(key.to_vec()))?;
    Ok([
        format!("CREATE TABLE {target} ({})", defs.join(", ")),
        format!("REVOKE ALL ON {target} FROM PUBLIC"),
        format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {target} TO {table_api}"),
        format!("GRANT USAGE ON SCHEMA {schema} TO {table_api}"),
    ]
    .into_iter()
    .map(plain)
    .collect())
}

/// Step 5 audit. Binds: schema, table, owning role, Table API role, the column signature
/// and the primary key (`''` for a table with none). The owner and the Table API role are the only grantees,
/// and the Table API role holds exactly row DML. A seventh bind, the relay role, is a third grantee
/// that holds exactly `SELECT`; `''` means CDC is off. An eighth, the writer of a synced table, is a
/// fourth that holds exactly row DML; `''` means the writer holds nothing. A ninth, `true`, lets
/// the relay hold `SELECT` only while the table is in a publication, and nothing else.
pub const AUDIT_OPERATIONAL_RELATION: &str = "\
WITH r AS (SELECT c.oid AS reloid, c.relowner, \
    coalesce(c.relacl, pg_catalog.acldefault('r', c.relowner)) AS acl \
  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
  WHERE n.nspname = $1::text AND c.relname = $2::text AND c.relkind = 'r'), \
grants AS (SELECT a.grantee, a.privilege_type FROM r, pg_catalog.aclexplode(r.acl) AS a) \
SELECT coalesce(min(problem), '') FROM ( \
  SELECT 'relation ' || $2::text || ' missing' AS problem WHERE NOT EXISTS (SELECT 1 FROM r) \
  UNION ALL SELECT 'relation ' || $2::text || ' owner' FROM r \
    WHERE pg_catalog.pg_get_userbyid(relowner) <> $3::text \
  UNION ALL SELECT 'relation ' || $2::text || ' grant to PUBLIC' FROM grants WHERE grantee = 0 \
  UNION ALL SELECT 'relation ' || $2::text || ' grantee ' || pg_catalog.pg_get_userbyid(grantee) \
    FROM grants WHERE grantee <> 0 \
      AND pg_catalog.pg_get_userbyid(grantee) NOT IN ($3::text, $4::text, $7::text, $8::text) \
  UNION ALL SELECT 'relation ' || $2::text || ' writer privileges' FROM r WHERE $8::text <> '' \
    AND coalesce((SELECT string_agg(privilege_type, ',' ORDER BY privilege_type) FROM grants \
      WHERE grantee <> 0 AND pg_catalog.pg_get_userbyid(grantee) = $8::text), '') \
      <> 'DELETE,INSERT,SELECT,UPDATE' \
  UNION ALL SELECT 'relation ' || $2::text || ' table api privileges' FROM r \
    WHERE coalesce((SELECT string_agg(privilege_type, ',' ORDER BY privilege_type) FROM grants \
      WHERE grantee <> 0 AND pg_catalog.pg_get_userbyid(grantee) = $4::text), '') \
      <> 'DELETE,INSERT,SELECT,UPDATE' \
  UNION ALL SELECT 'relation ' || $2::text || ' relay privileges' FROM r WHERE $7::text <> '' \
    AND coalesce((SELECT string_agg(privilege_type, ',' ORDER BY privilege_type) FROM grants \
      WHERE grantee <> 0 AND pg_catalog.pg_get_userbyid(grantee) = $7::text), '') \
      <> CASE WHEN $9::text = 'true' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_publication_rel p \
        WHERE p.prrelid = r.reloid) THEN '' ELSE 'SELECT' END \
  UNION ALL SELECT 'relation ' || $2::text || ' columns' FROM r WHERE \
    (SELECT string_agg(a.attname || ' ' || pg_catalog.format_type(a.atttypid, a.atttypmod) \
       || CASE WHEN a.attnotnull THEN ' not null' ELSE '' END, ', ' ORDER BY a.attnum) \
     FROM pg_catalog.pg_attribute a \
     WHERE a.attrelid = r.reloid AND a.attnum > 0 AND NOT a.attisdropped) \
    IS DISTINCT FROM $5::text \
  UNION ALL SELECT 'relation ' || $2::text || ' primary key' FROM r WHERE \
    coalesce((SELECT string_agg(a.attname, ',' ORDER BY k.ord) FROM pg_catalog.pg_index i \
     CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
     JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
     WHERE i.indrelid = r.reloid AND i.indisprimary), '') <> $6::text \
) AS p";

/// [`AUDIT_OPERATIONAL_RELATION`] bound to the signature and key that
/// [`render_operational_relation`] builds, with CDC off.
pub fn audit_operational_relation(
    rel: &PgRelation,
    cols: &[ColumnDdl],
    key: &[ColumnName],
    roles: &OrgRoles,
) -> Statement {
    audit_operational_relation_for_relay(rel, cols, key, roles, "")
}

/// As [`audit_operational_relation`], with the relay role expected to hold `SELECT` (D-CDC7).
pub fn audit_operational_relation_for_relay(
    rel: &PgRelation,
    cols: &[ColumnDdl],
    key: &[ColumnName],
    roles: &OrgRoles,
    relay: &str,
) -> Statement {
    audit_relation(rel, cols, key, roles, relay, "", false)
}

/// The audit of a relation that goes by the table's row (P12.48). With a row, the writer holds
/// exactly row DML, and the relay holds `SELECT` only while the table is in a publication. With no
/// row it is [`audit_operational_relation_for_relay`]. `relay` is `''` when CDC is off.
pub fn audit_synced_relation(
    rel: &PgRelation,
    cols: &[ColumnDdl],
    key: &[ColumnName],
    roles: &OrgRoles,
    row: Option<&SyncedRow>,
    relay: &str,
) -> Statement {
    let writer = row.map_or("", |_| roles.writer.as_str());
    audit_relation(rel, cols, key, roles, relay, writer, row.is_some())
}

/// [`AUDIT_OPERATIONAL_RELATION`] bound.
fn audit_relation(
    rel: &PgRelation,
    cols: &[ColumnDdl],
    key: &[ColumnName],
    roles: &OrgRoles,
    relay: &str,
    writer: &str,
    relay_while_published: bool,
) -> Statement {
    let (signature, primary_key) = catalog_signature(cols, &KeyDdl::Columns(key.to_vec()));
    Statement::new(
        AUDIT_OPERATIONAL_RELATION.to_owned(),
        vec![
            text(rel.schema.as_str()),
            text(rel.table.as_str()),
            text(&roles.owner),
            text(&roles.table_api),
            text(signature),
            text(primary_key),
            text(relay),
            text(writer),
            text(relay_while_published.to_string()),
        ],
    )
}

/// The Operational retirement cut: `INSERT`, `UPDATE` and `DELETE` leave the Table API
/// role. `SELECT` stays (D-CT60). The caller runs it in the cut's transaction.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_operational_revoke(
    rel: &PgRelation,
    roles: &OrgRoles,
) -> Result<Statement, WriteError> {
    let target = qualified(rel)?;
    let (_, _, table_api) = roles.quoted()?;
    Ok(plain(format!(
        "REVOKE INSERT, UPDATE, DELETE ON {target} FROM {table_api}"
    )))
}

const CREATE_CDC_PROGRESS: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.cdc_progress (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  slot_epoch int NOT NULL, slot text NOT NULL, system_id text NOT NULL, timeline bigint NOT NULL,
  processed_through pg_lsn NOT NULL)";

const CREATE_CDC_TABLE_PROGRESS: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.cdc_table_progress (
  table_id bytea NOT NULL, generation int NOT NULL, relation_oid oid NOT NULL,
  boundary bytea NOT NULL, last_lsn pg_lsn, last_class smallint, last_ordinal bigint,
  copy_lsn pg_lsn, copy_rows bigint, copied_at timestamptz,
  PRIMARY KEY (table_id, generation))";

const CREATE_CDC_REQUEST: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.cdc_request (
  request_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, reason text NOT NULL,
  tables bytea[] NOT NULL DEFAULT '{}', created_at timestamptz NOT NULL DEFAULT now(),
  answered_at timestamptz, detail text)";

/// Orgs provisioned before the request row carried a detail.
const ADD_CDC_REQUEST_DETAIL: &str =
    "ALTER TABLE stair_meta.cdc_request ADD COLUMN IF NOT EXISTS detail text";

/// A `NOT VALID` check whose rows are validated afterwards, so an apply on a table that already
/// holds rows names the column that fails (D-CDC9).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcCheck {
    /// Constraint name.
    pub constraint: String,
    /// The column the check bounds; `None` for the per-row bound.
    pub column: Option<ColumnName>,
    /// `ALTER TABLE … ADD CONSTRAINT … NOT VALID`, replacing a constraint of the same name.
    pub add: Statement,
    /// `ALTER TABLE … VALIDATE CONSTRAINT …`.
    pub validate: Statement,
}

/// U-1 refuses a composite key member beyond this share of the bytes left: JSON escaping turns
/// one byte into at most six.
const KEY_ESCAPE_FACTOR: usize = 6;
/// Per composite-key member: quotes, id, colon and comma; and a fixed-width value's longest form.
const KEY_MEMBER_OVERHEAD: usize = 18;
const KEY_FIXED_MEMBER: usize = 40;
/// Record bytes besides cell payloads: table id, versions, arrival time, source position, flags.
const RECORD_OVERHEAD: usize = 128;
/// A cell's tag, length and longest fixed-width payload, and a variable cell's tag and length.
const FIXED_CELL_BYTES: usize = 32;
const VARIABLE_CELL_BYTES: usize = 16;
const TIMESTAMP_LOW: &str = "'0001-01-01 00:00:00'";
const TIMESTAMP_HIGH: &str = "'9999-12-31 23:59:59.999999'";
const TIMESTAMPTZ_LOW: &str = "'0001-01-01 00:00:00+00'";
const TIMESTAMPTZ_HIGH: &str = "'9999-12-31 23:59:59.999999+00'";

/// Step 3 additions, in the caller's transaction: the three CDC tables and the relay role's
/// grants. The relay role writes the two progress tables and may only insert requests; the
/// owning role answers them. It appends and reads change log streams like the Table API role.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `relay` is not a plain identifier.
pub fn render_cdc_meta(relay: &str) -> Result<Vec<Statement>, WriteError> {
    let relay = ident(relay, "identifier: relay role")?;
    Ok([
        CREATE_CDC_PROGRESS.to_owned(),
        CREATE_CDC_TABLE_PROGRESS.to_owned(),
        CREATE_CDC_REQUEST.to_owned(),
        ADD_CDC_REQUEST_DETAIL.to_owned(),
        format!("GRANT USAGE ON SCHEMA stair_meta TO {relay}"),
        format!(
            "GRANT SELECT, INSERT, UPDATE ON stair_meta.cdc_progress, \
             stair_meta.cdc_table_progress TO {relay}"
        ),
        format!("GRANT SELECT, INSERT ON stair_meta.cdc_request TO {relay}"),
        format!(
            "GRANT SELECT, INSERT, UPDATE ON stair_meta.log_counter, stair_meta.log_entry, \
             stair_meta.log_file TO {relay}"
        ),
        format!("GRANT SELECT ON stair_meta.log_stream, stair_meta.log_progress TO {relay}"),
    ]
    .into_iter()
    .map(plain)
    .collect())
}

/// Step 2 addition: the relay's `LOGIN REPLICATION` role and its `CONNECT` on the org database.
/// `password` is the value the controller wrote to the secret file.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier, or a password
/// holding a NUL or a backslash.
pub fn render_relay_role(
    db: &str,
    relay: &str,
    password: LoginPassword<'_>,
) -> Result<Vec<Statement>, WriteError> {
    let create = render_login_role(relay, password, false)?;
    let relay = ident(relay, "identifier: relay role")?;
    let db = ident(db, "identifier: org database")?;
    Ok(vec![
        create,
        plain(grant_replication(&relay)),
        plain(format!("GRANT CONNECT ON DATABASE {db} TO {relay}")),
    ])
}

/// An existing relay role: set its password and make sure it can replicate (P12.38 D-CDC12).
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier, or a password
/// holding a NUL or a backslash.
pub fn render_relay_alter(
    relay: &str,
    password: LoginPassword<'_>,
) -> Result<Vec<Statement>, WriteError> {
    let alter = render_login_role(relay, password, true)?;
    let relay = ident(relay, "identifier: relay role")?;
    Ok(vec![alter, plain(grant_replication(&relay))])
}

/// Replication for the relay role. Amazon RDS lets no role hold `REPLICATION`: it grants the
/// role `rds_replication` instead, so that role's presence picks the grant (P12.38 D-CDC12).
/// `relay` is already a quoted identifier.
fn grant_replication(relay: &str) -> String {
    format!(
        "DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'rds_replication') \
         THEN GRANT rds_replication TO {relay}; ELSE ALTER ROLE {relay} REPLICATION; END IF; END $$"
    )
}

/// The relay role's end: every grant it holds, then the role. The owning role may revoke what it
/// granted but may not `DROP OWNED BY` a role it cannot `SET ROLE` to. Run after
/// [`render_cdc_off`] so no walsender or publication still names the role.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_relay_drop(db: &str, relay: &str) -> Result<Vec<Statement>, WriteError> {
    let relay = ident(relay, "identifier: relay role")?;
    let db = ident(db, "identifier: org database")?;
    Ok([
        format!("REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {relay}"),
        // Step 3 may not have created the schema yet when the apply that made the role failed.
        format!(
            "DO $$ BEGIN IF to_regnamespace('stair_meta') IS NOT NULL THEN \
             REVOKE ALL ON ALL TABLES IN SCHEMA stair_meta FROM {relay}; \
             REVOKE ALL ON SCHEMA stair_meta FROM {relay}; END IF; END $$"
        ),
        format!("REVOKE ALL ON DATABASE {db} FROM {relay}"),
        format!("DROP ROLE {relay}"),
    ]
    .into_iter()
    .map(plain)
    .collect())
}

/// `absent`, `ours` (a `LOGIN` role with `REPLICATION` or membership in `rds_replication`) or
/// `foreign`. Binds: role name.
pub const OBSERVE_RELAY_ROLE: &str = "\
SELECT coalesce(min(CASE WHEN r.rolcanlogin AND (r.rolreplication OR EXISTS (\
SELECT 1 FROM pg_catalog.pg_auth_members m JOIN pg_catalog.pg_roles g ON g.oid = m.roleid \
WHERE g.rolname = 'rds_replication' AND m.member = r.oid)) THEN 'ours' ELSE 'foreign' END), \
'absent') FROM pg_catalog.pg_roles r WHERE r.rolname = $1::text";

/// [`OBSERVE_RELAY_ROLE`] bound.
pub fn observe_relay_role(relay: &str) -> Statement {
    Statement::new(OBSERVE_RELAY_ROLE.to_owned(), vec![text(relay)])
}

/// `publish` flags of the main publication: keyed tables, every change (D-CDC15).
pub const PUBLISH_MAIN: &str = "insert, update, delete, truncate";

/// `publish` flags of the insert publication: keyless tables, inserts and truncates (D-CDC14).
pub const PUBLISH_INSERT: &str = "insert, truncate";

/// Step 5: a publication, empty, with the change kinds `publish` names ([`PUBLISH_MAIN`] or
/// [`PUBLISH_INSERT`]). It never covers every table in the database (CDC-L5).
///
/// # Errors
///
/// A Permanent [`WriteError`] when `publication` is not a plain identifier.
pub fn render_publication_with(
    publication: &str,
    publish: &'static str,
) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "CREATE PUBLICATION {} WITH (publish = '{publish}')",
        ident(publication, "identifier: publication")?
    )))
}

/// [`render_publication_with`] for the main publication.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `publication` is not a plain identifier.
pub fn render_publication(publication: &str) -> Result<Statement, WriteError> {
    render_publication_with(publication, PUBLISH_MAIN)
}

/// `''` when absent, `all` for a publication that lists every table, else its `publish` flags in
/// the spelling of [`PUBLISH_MAIN`]. Binds: publication.
pub const OBSERVE_PUBLICATION: &str = "\
SELECT coalesce(min(CASE WHEN puballtables THEN 'all' ELSE concat_ws(', ', \
CASE WHEN pubinsert THEN 'insert' END, CASE WHEN pubupdate THEN 'update' END, \
CASE WHEN pubdelete THEN 'delete' END, CASE WHEN pubtruncate THEN 'truncate' END) END), '') \
FROM pg_catalog.pg_publication WHERE pubname = $1::text";

/// [`OBSERVE_PUBLICATION`] bound; `''` when absent.
pub fn observe_publication(publication: &str) -> Statement {
    Statement::new(OBSERVE_PUBLICATION.to_owned(), vec![text(publication)])
}

/// `present` when the publication lists the relation, else `''`. Binds: publication, schema, table.
pub const OBSERVE_PUBLISHED: &str = "\
SELECT coalesce(min('present'), '') FROM pg_catalog.pg_publication_tables \
WHERE pubname = $1::text AND schemaname = $2::text AND tablename = $3::text";

/// [`OBSERVE_PUBLISHED`] bound.
pub fn observe_published(publication: &str, rel: &PgRelation) -> Statement {
    Statement::new(
        OBSERVE_PUBLISHED.to_owned(),
        vec![
            text(publication),
            text(rel.schema.as_str()),
            text(rel.table.as_str()),
        ],
    )
}

/// Step 5, in the transaction that creates the relation: publish it, set `REPLICA IDENTITY FULL`
/// (D-CDC3) and let the relay role read it.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_publish_relation(
    publication: &str,
    rel: &PgRelation,
    relay: &str,
) -> Result<Vec<Statement>, WriteError> {
    let target = qualified(rel)?;
    let publication = ident(publication, "identifier: publication")?;
    let relay = ident(relay, "identifier: relay role")?;
    Ok([
        format!("ALTER PUBLICATION {publication} ADD TABLE {target}"),
        format!("ALTER TABLE {target} REPLICA IDENTITY FULL"),
        format!("GRANT SELECT ON {target} TO {relay}"),
    ]
    .into_iter()
    .map(plain)
    .collect())
}

/// Step 5, for a keyless relation: publish it in the insert publication and let the relay role
/// read it. No `REPLICA IDENTITY` statement: there is no key and no update to identify (D-CDC14).
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_publish_keyless_relation(
    publication: &str,
    rel: &PgRelation,
    relay: &str,
) -> Result<Vec<Statement>, WriteError> {
    let target = qualified(rel)?;
    let publication = ident(publication, "identifier: publication")?;
    let relay = ident(relay, "identifier: relay role")?;
    Ok([
        format!("ALTER PUBLICATION {publication} ADD TABLE {target}"),
        format!("GRANT SELECT ON {target} TO {relay}"),
    ]
    .into_iter()
    .map(plain)
    .collect())
}

/// A dropped table leaves the publication before its `DROP TABLE`.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_unpublish_relation(
    publication: &str,
    rel: &PgRelation,
) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "ALTER PUBLICATION {} DROP TABLE {}",
        ident(publication, "identifier: publication")?,
        qualified(rel)?
    )))
}

/// `settings.cdc` off: both publications, then the slot after ending its walsender. Each statement
/// is a no-op when its object is gone.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_cdc_off(main: &str, insert: &str, slot: &str) -> Result<Vec<Statement>, WriteError> {
    ident(slot, "identifier: slot")?;
    Ok(vec![
        plain(format!(
            "DROP PUBLICATION IF EXISTS {}",
            ident(main, "identifier: publication")?
        )),
        plain(format!(
            "DROP PUBLICATION IF EXISTS {}",
            ident(insert, "identifier: publication")?
        )),
        Statement::new(
            "SELECT pg_catalog.pg_terminate_backend(active_pid) FROM pg_catalog.pg_replication_slots \
             WHERE slot_name = $1::text AND active_pid IS NOT NULL"
                .to_owned(),
            vec![text(slot)],
        ),
        Statement::new(
            "SELECT pg_catalog.pg_drop_replication_slot(slot_name) FROM pg_catalog.pg_replication_slots \
             WHERE slot_name = $1::text"
                .to_owned(),
            vec![text(slot)],
        ),
    ])
}

/// Whether a column's value is the same width for every row.
fn fixed_width(ty: LogicalType) -> bool {
    matches!(
        ty,
        LogicalType::Integer
            | LogicalType::BigInt
            | LogicalType::DoublePrecision
            | LogicalType::Boolean
            | LogicalType::Timestamp
            | LogicalType::Timestamptz
    )
}

/// The byte length of a variable-width column's value in a check expression.
fn octet_length(name: &str, ty: LogicalType) -> String {
    match ty {
        LogicalType::Jsonb => format!("octet_length({name}::text)"),
        _ => format!("octet_length({name})"),
    }
}

/// D-CDC9: checks that keep every value U-1 refuses out of the table. Timestamps stay within years
/// 0001 to 9999, a text key column stays short enough for any encoded key to fit `max_key_bytes`,
/// and a row's encoded record stays within `max_record_bytes`. The caller adds every check, then
/// validates every check; a check that fails validation names its column.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier, or `cdc key
/// too wide` when the key columns leave no room for a text member.
pub fn render_cdc_checks(
    rel: &PgRelation,
    cols: &[ColumnDdl],
    key: &[ColumnName],
    max_key_bytes: usize,
    max_record_bytes: usize,
) -> Result<Vec<CdcCheck>, WriteError> {
    let target = qualified(rel)?;
    let check = |constraint: String, column: Option<&ColumnName>, expr: String| CdcCheck {
        add: plain(format!(
            "ALTER TABLE {target} DROP CONSTRAINT IF EXISTS \"{constraint}\", \
             ADD CONSTRAINT \"{constraint}\" CHECK ({expr}) NOT VALID"
        )),
        validate: plain(format!(
            "ALTER TABLE {target} VALIDATE CONSTRAINT \"{constraint}\""
        )),
        column: column.cloned(),
        constraint,
    };
    let mut checks = Vec::new();
    let mut variable_cells = Vec::new();
    for (index, col) in cols.iter().enumerate() {
        let name = ident(col.name.as_str(), "identifier: column")?;
        match col.ty {
            LogicalType::Timestamp => checks.push(check(
                format!("stair_cdc_ts_{index}"),
                Some(&col.name),
                format!("{name} BETWEEN {TIMESTAMP_LOW}::timestamp AND {TIMESTAMP_HIGH}::timestamp"),
            )),
            LogicalType::Timestamptz => checks.push(check(
                format!("stair_cdc_ts_{index}"),
                Some(&col.name),
                format!(
                    "{name} BETWEEN {TIMESTAMPTZ_LOW}::timestamptz AND {TIMESTAMPTZ_HIGH}::timestamptz"
                ),
            )),
            ty if !fixed_width(ty) => variable_cells.push(octet_length(&name, ty)),
            _ => {}
        }
    }
    let key_cols: Vec<&ColumnDdl> = key
        .iter()
        .filter_map(|name| cols.iter().find(|col| col.name == *name))
        .collect();
    let variable_keys = key_cols.iter().filter(|col| !fixed_width(col.ty)).count();
    let fixed_keys = key_cols.len() - variable_keys;
    let key_bound = if key_cols.len() <= 1 {
        max_key_bytes
    } else {
        max_key_bytes
            .saturating_sub(2 + fixed_keys * KEY_FIXED_MEMBER + variable_keys * KEY_MEMBER_OVERHEAD)
            / (KEY_ESCAPE_FACTOR * variable_keys.max(1))
    };
    if variable_keys > 0 && key_bound == 0 {
        return Err(refused("cdc key too wide"));
    }
    for (index, col) in cols.iter().enumerate() {
        if key.contains(&col.name) && !fixed_width(col.ty) {
            let name = ident(col.name.as_str(), "identifier: key column")?;
            checks.push(check(
                format!("stair_cdc_key_{index}"),
                Some(&col.name),
                format!("{} <= {key_bound}", octet_length(&name, col.ty)),
            ));
        }
    }
    let fixed_cells = cols.iter().filter(|col| fixed_width(col.ty)).count();
    let constant = RECORD_OVERHEAD
        + max_key_bytes
        + fixed_cells * FIXED_CELL_BYTES
        + variable_cells.len() * VARIABLE_CELL_BYTES;
    if constant > max_record_bytes {
        return Err(refused("cdc row too wide"));
    }
    if !variable_cells.is_empty() {
        let payload = variable_cells
            .iter()
            .map(|len| format!("coalesce({len}, 0)"))
            .collect::<Vec<_>>()
            .join(" + ");
        checks.push(check(
            "stair_cdc_row".to_owned(),
            None,
            format!("{payload} + {constant} <= {max_record_bytes}"),
        ));
    }
    Ok(checks)
}

/// `'<n total>/<n validated>'` of the relation's `stair_cdc_*` constraints. Binds: schema, table.
pub const OBSERVE_CDC_CHECKS: &str = "\
SELECT count(*)::text || '/' || (count(*) FILTER (WHERE k.convalidated))::text \
FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class c ON c.oid = k.conrelid \
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
WHERE n.nspname = $1::text AND c.relname = $2::text AND k.contype = 'c' \
AND k.conname LIKE 'stair\\_cdc\\_%'";

/// [`OBSERVE_CDC_CHECKS`] bound.
pub fn observe_cdc_checks(rel: &PgRelation) -> Statement {
    Statement::new(
        OBSERVE_CDC_CHECKS.to_owned(),
        vec![text(rel.schema.as_str()), text(rel.table.as_str())],
    )
}

/// `'present'` when the relation exists, else `''`. Binds: schema, table.
pub const OBSERVE_RELATION: &str = "\
SELECT coalesce(min('present'), '') FROM pg_catalog.pg_class c \
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
WHERE n.nspname = $1::text AND c.relname = $2::text AND c.relkind = 'r'";

/// [`OBSERVE_RELATION`] bound.
pub fn observe_relation(rel: &PgRelation) -> Statement {
    Statement::new(
        OBSERVE_RELATION.to_owned(),
        vec![text(rel.schema.as_str()), text(rel.table.as_str())],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roles() -> OrgRoles {
        OrgRoles {
            owner: "stair_owner".to_owned(),
            writer: "stair_acme_writer".to_owned(),
            table_api: "stair_acme_table_api".to_owned(),
        }
    }

    fn relation() -> PgRelation {
        PgRelation {
            schema: PgSchema::new("stair_lake").expect("schema"),
            table: ObjectName::new("t_ab"),
        }
    }

    fn col(name: &str, ty: LogicalType, nullable: bool) -> ColumnDdl {
        ColumnDdl {
            name: ColumnName::new(name),
            ty,
            nullable,
        }
    }

    fn sqls(statements: &[Statement]) -> Vec<&str> {
        statements.iter().map(Statement::sql).collect()
    }

    #[test]
    fn org_grants_revoke_public_and_grant_connect_to_the_two_roles_only() {
        let schema = PgSchema::new("stair_lake").expect("schema");
        let out = render_org_grants("stair_acme", &schema, &roles()).expect("grants");
        let sql = sqls(&out);

        assert_eq!(
            sql[0],
            "REVOKE CONNECT, TEMPORARY, CREATE ON DATABASE \"stair_acme\" FROM PUBLIC"
        );
        assert_eq!(
            sql[1],
            "GRANT CONNECT ON DATABASE \"stair_acme\" TO \"stair_acme_writer\", \"stair_acme_table_api\""
        );
        assert_eq!(
            sql[2],
            "GRANT stair_table_reader TO \"stair_acme_table_api\""
        );
        assert_eq!(sql[3], "CREATE SCHEMA \"stair_lake\"");
        assert_eq!(
            sql[4],
            "GRANT USAGE, CREATE ON SCHEMA \"stair_lake\" TO \"stair_acme_writer\""
        );
        assert_eq!(
            sql[5],
            "GRANT USAGE ON SCHEMA \"stair_lake\" TO \"stair_acme_table_api\""
        );
        assert_eq!(sql.len(), 6);
    }

    #[test]
    fn a_role_created_again_gets_what_the_org_grants_gave_it() {
        let schema = PgSchema::new("stair_lake").expect("schema");

        let writer = render_writer_grants("stair_acme", &schema, "stair_acme_writer");
        let table_api = render_table_api_grants("stair_acme", &schema, "stair_acme_table_api");

        assert_eq!(
            sqls(&writer.expect("writer")),
            [
                "GRANT CONNECT ON DATABASE \"stair_acme\" TO \"stair_acme_writer\"",
                "GRANT USAGE, CREATE ON SCHEMA \"stair_lake\" TO \"stair_acme_writer\"",
            ]
        );
        assert_eq!(
            sqls(&table_api.expect("table api")),
            [
                "GRANT CONNECT ON DATABASE \"stair_acme\" TO \"stair_acme_table_api\"",
                "GRANT stair_table_reader TO \"stair_acme_table_api\"",
                "GRANT USAGE ON SCHEMA \"stair_lake\" TO \"stair_acme_table_api\"",
            ]
        );
    }

    #[test]
    fn meta_grants_exactly_the_privilege_table_and_calls_no_ensure() {
        let out = render_meta(&roles()).expect("meta");
        let sql = sqls(&out);
        let grants: Vec<&str> = sql
            .iter()
            .copied()
            .filter(|s| s.starts_with("GRANT"))
            .collect();

        assert_eq!(
            grants,
            [
                "GRANT USAGE ON SCHEMA stair_meta TO \"stair_acme_writer\", \"stair_acme_table_api\"",
                "GRANT SELECT, INSERT, UPDATE, DELETE ON stair_meta.writer_progress TO \"stair_acme_writer\"",
                "GRANT INSERT ON stair_meta.dead_letter TO \"stair_acme_writer\"",
                "GRANT SELECT ON stair_meta.table_binding TO \"stair_acme_writer\", \"stair_acme_table_api\"",
                "GRANT SELECT, INSERT, UPDATE ON stair_meta.table_api_request TO \"stair_acme_table_api\"",
                "GRANT SELECT ON stair_meta.log_stream TO \"stair_acme_table_api\"",
                "GRANT SELECT, INSERT, UPDATE ON stair_meta.log_counter, stair_meta.log_entry, stair_meta.log_file TO \"stair_acme_table_api\"",
                "GRANT SELECT ON stair_meta.log_stream, stair_meta.log_counter, stair_meta.log_entry, stair_meta.log_file, stair_meta.log_progress TO \"stair_acme_writer\"",
                "GRANT INSERT, UPDATE ON stair_meta.log_progress TO \"stair_acme_writer\"",
                "GRANT SELECT, INSERT, UPDATE, DELETE ON stair_meta.lake_key_file, stair_meta.lake_key_index, stair_meta.lake_key_head TO \"stair_acme_writer\"",
                "GRANT UPDATE, DELETE ON stair_meta.log_counter, stair_meta.log_entry, stair_meta.log_file TO \"stair_acme_writer\"",
                "GRANT INSERT ON stair_meta.log_file TO \"stair_acme_writer\"",
                "GRANT INSERT ON stair_meta.log_entry TO \"stair_acme_writer\"",
                "GRANT SELECT, INSERT, UPDATE, DELETE ON stair_meta.run, stair_meta.schedule_slot TO \"stair_acme_writer\"",
                "GRANT SELECT, INSERT, UPDATE ON stair_meta.run TO \"stair_acme_table_api\"",
                "GRANT SELECT ON stair_meta.schedule_slot TO \"stair_acme_table_api\"",
                "GRANT SELECT, DELETE ON stair_meta.saved_row TO \"stair_acme_writer\"",
                "GRANT UPDATE (refused) ON stair_meta.saved_row TO \"stair_acme_writer\"",
            ]
        );
        assert!(
            sql.iter()
                .all(|s| !s.contains("PUBLIC") && !s.contains("SET ROLE"))
        );
        assert!(sql.iter().any(|s| s.contains("stair_meta.table_binding (")));
    }

    #[test]
    fn the_key_index_tables_are_created_granted_to_the_writer_only_and_audited() {
        let out = render_meta(&roles()).expect("meta");
        let sql = sqls(&out);
        for table in ["lake_key_file", "lake_key_index", "lake_key_head"] {
            let create = format!("CREATE TABLE IF NOT EXISTS stair_meta.{table} (");
            assert!(sql.iter().any(|s| s.starts_with(&create)), "{table}");
            assert!(
                AUDIT_META.contains(&format!("('{table}'")),
                "{table} audited"
            );
        }
        assert!(
            sql.iter()
                .filter(|s| s.contains("lake_key_index") && s.starts_with("GRANT"))
                .all(|s| s.ends_with("TO \"stair_acme_writer\"")),
            "the Table API role gets nothing on the key index"
        );
    }

    #[test]
    fn the_key_index_purge_deletes_index_head_then_files_for_one_table_id() {
        let out = render_key_index_purge([0xab; 16]);
        let sql = sqls(&out);
        assert_eq!(
            sql,
            [
                "DELETE FROM stair_meta.lake_key_index WHERE table_id = decode($1::text, 'hex')",
                "DELETE FROM stair_meta.lake_key_head WHERE table_id = decode($1::text, 'hex')",
                "DELETE FROM stair_meta.lake_key_file WHERE table_id = decode($1::text, 'hex')",
            ]
        );
        assert!(out.iter().all(|s| s.params() == [text("ab".repeat(16))]));
    }

    #[test]
    fn writer_progress_grant_matches_the_audit_expectation() {
        let out = render_meta(&roles()).expect("meta");
        let grant = sqls(&out)
            .into_iter()
            .find(|s| s.contains("ON stair_meta.writer_progress TO"))
            .expect("writer_progress grant");
        let privs = grant
            .strip_prefix("GRANT ")
            .and_then(|rest| rest.split_once(" ON "))
            .map(|(list, _)| list)
            .expect("privilege list");
        let mut granted: Vec<&str> = privs.split(", ").collect();
        granted.sort_unstable();
        let (_, after) = AUDIT_META
            .split_once("'writer_progress'")
            .expect("writer_progress audit row");
        let wanted = after
            .split_once("'writer,stream,partition', '")
            .and_then(|(_, rest)| rest.split_once('\''))
            .map(|(list, _)| list)
            .expect("audit writer privileges");
        assert_eq!(granted.join(","), wanted);
    }

    #[test]
    fn egress_meta_grants_only_its_progress_rows_and_turns_row_security_on_last() {
        // V30 (rendering): the policies exist before row security is enabled, so the writer role
        // is never locked out.
        let out = render_egress_meta(&roles(), "stair_acme_egress").expect("egress meta");
        let sql = sqls(&out);
        let grants: Vec<&str> = sql
            .iter()
            .copied()
            .filter(|s| s.starts_with("GRANT"))
            .collect();
        assert_eq!(
            grants,
            [
                "GRANT USAGE ON SCHEMA stair_meta TO \"stair_acme_egress\"",
                "GRANT SELECT ON stair_meta.table_binding TO \"stair_acme_egress\"",
                "GRANT SELECT, INSERT, UPDATE ON stair_meta.writer_progress TO \"stair_acme_egress\"",
            ]
        );
        let create = |name: &str| {
            sql.iter()
                .position(|s| s.starts_with(&format!("CREATE POLICY {name} ")))
                .expect(name)
        };
        let enable = sql
            .iter()
            .position(|s| s.ends_with("ENABLE ROW LEVEL SECURITY"))
            .expect("enable");
        assert!(create("sink_all") < enable && create("egress_own") < enable);
        assert!(sql[create("sink_all")].contains("TO \"stair_acme_writer\""));
        assert!(sql[create("egress_own")].contains("LIKE 'egress:%'"));
        let wanted = AUDIT_META
            .split_once("'writer,stream,partition', 'DELETE,INSERT,SELECT,UPDATE', '', '")
            .and_then(|(_, rest)| rest.split_once('\''))
            .map(|(list, _)| list)
            .expect("audit egress privileges");
        assert_eq!(wanted, "INSERT,SELECT,UPDATE");
    }

    #[test]
    fn egress_role_statements_carry_the_password_only_in_the_role_statement() {
        let create =
            render_egress_role("org_db", "stair_acme_egress", LoginPassword::Verifier("pw"))
                .expect("create");
        let create = sqls(&create);
        assert_eq!(
            create[0],
            "CREATE ROLE \"stair_acme_egress\" LOGIN PASSWORD 'pw'"
        );
        assert_eq!(
            create[1],
            "GRANT CONNECT ON DATABASE \"org_db\" TO \"stair_acme_egress\""
        );
        assert!(render_egress_role("org_db", "bad name", LoginPassword::Verifier("pw")).is_err());
        assert!(
            render_egress_role(
                "org_db",
                "stair_acme_egress",
                LoginPassword::Verifier("p\\w")
            )
            .is_err()
        );
        let meta = render_egress_meta(&roles(), "stair_acme_egress").expect("meta");
        assert!(sqls(&meta).iter().all(|s| !s.contains("PASSWORD")));
    }

    #[test]
    fn seeding_is_added_in_the_provisioned_ddl_and_expected_by_the_audit() {
        // V9: the provisioned DDL adds `seeding` after the table exists, so the column is last,
        // exactly where the audit expects it.
        let meta = render_meta(&roles()).expect("meta");
        let out = sqls(&meta);
        let create = out
            .iter()
            .position(|s| s.starts_with("CREATE TABLE IF NOT EXISTS stair_meta.writer_progress"))
            .expect("progress table");
        assert_eq!(out[create + 1], ADD_SEEDING);
        assert!(ADD_SEEDING.contains("ADD COLUMN IF NOT EXISTS seeding boolean NOT NULL"));
        assert!(
            AUDIT_META
                .contains("updated_at timestamp with time zone not null, seeding boolean not null"),
            "the audit expects `seeding` as the last writer_progress column"
        );
    }

    #[test]
    fn render_meta_creates_the_five_log_tables() {
        let out = render_meta(&roles()).expect("meta");
        for table in [
            "log_stream (",
            "log_counter (",
            "log_file (",
            "log_entry (",
            "log_progress (",
        ] {
            let want = format!("CREATE TABLE IF NOT EXISTS stair_meta.{table}");
            assert!(sqls(&out).iter().any(|s| s.starts_with(&want)), "{table}");
        }
    }

    #[test]
    fn render_log_stream_mints_the_instance_and_one_counter_with_do_nothing() {
        let out = render_log_stream("t_orders").expect("stream");
        let sql = sqls(&out);
        assert_eq!(sql.len(), 2);
        assert!(sql[0].contains("uuid_send(gen_random_uuid())"));
        assert!(sql[0].ends_with("ON CONFLICT DO NOTHING"));
        assert!(sql[1].contains("VALUES ($1::text, 0, 0, 0, 0)"));
        assert!(sql[1].ends_with("ON CONFLICT DO NOTHING"));
        assert!(out.iter().all(|s| s.param_count() == 1));
        assert!(!sql.iter().any(|s| s.contains("t_orders")));
        assert!(render_log_stream("").is_err());
    }

    #[test]
    fn observe_log_stream_reads_the_tombstone_by_bind() {
        let stmt = observe_log_stream("t_orders");
        assert!(stmt.sql().contains("dropped_at"));
        assert!(stmt.sql().contains("stream = $1::text"));
        assert_eq!(stmt.param_count(), 1);
    }

    #[test]
    fn a_live_stream_is_partition_zero() {
        assert_eq!(info_of("live").unwrap().partitions, [Partition::new(0)]);
        assert_eq!(
            described("live").unwrap(),
            Some(StreamInfo {
                partitions: vec![Partition::new(0)]
            })
        );
    }

    #[test]
    fn a_tombstoned_stream_is_refused_with_log_stream_dropped() {
        let err = info_of("dropped").unwrap_err();
        assert!(
            matches!(err, ProvisionError::Refused(ref msg) if msg.contains("log stream dropped")),
            "{err:?}"
        );
        assert_eq!(described("dropped").unwrap(), None);
    }

    #[test]
    fn describe_of_an_absent_name_is_none_and_missing_after_insert_is_unavailable() {
        assert_eq!(described("").unwrap(), None);
        assert!(matches!(
            info_of(""),
            Err(ProvisionError::Unavailable(ref msg)) if msg.contains("log stream missing")
        ));
    }

    #[test]
    fn binding_retire_tombstones_the_bound_stream_in_the_same_statement() {
        let out = render_binding_retire([7; 16]);
        let cut = sqls(&out)
            .into_iter()
            .find(|s| s.contains("table_binding SET retired_at"))
            .expect("cut");
        assert!(cut.contains("UPDATE stair_meta.log_stream SET dropped_at = now()"));
        assert!(cut.contains("stream IN (SELECT stream FROM marked)"));
    }

    #[test]
    fn binding_purge_drops_the_relation_and_deletes_the_row_by_bind() {
        let drop_sql = render_relation_drop(&relation()).expect("drop");
        assert_eq!(
            drop_sql.sql(),
            "DROP TABLE IF EXISTS \"stair_lake\".\"t_ab\""
        );
        let delete = render_binding_delete([7; 16]);
        assert!(
            delete
                .sql()
                .contains("DELETE FROM stair_meta.table_binding")
        );
        assert!(delete.sql().contains("decode($1::text, 'hex')"));
        assert_eq!(delete.param_count(), 1);
    }

    #[test]
    fn operational_relation_grants_row_dml_to_the_table_api_role_and_keeps_the_owner() {
        let public = PgRelation {
            schema: PgSchema::public(),
            table: ObjectName::new("t_ab"),
        };
        let cols = [
            col("id", LogicalType::BigInt, false),
            col("n", LogicalType::Varchar, true),
        ];
        let key = [ColumnName::new("id")];
        let out = render_operational_relation(&public, &cols, &key, &roles()).expect("relation");
        let sql = sqls(&out);

        assert_eq!(
            sql,
            [
                "CREATE TABLE \"public\".\"t_ab\" (\"id\" BIGINT NOT NULL, \"n\" VARCHAR, PRIMARY KEY (\"id\"))",
                "REVOKE ALL ON \"public\".\"t_ab\" FROM PUBLIC",
                "GRANT SELECT, INSERT, UPDATE, DELETE ON \"public\".\"t_ab\" TO \"stair_acme_table_api\"",
                "GRANT USAGE ON SCHEMA \"public\" TO \"stair_acme_table_api\"",
            ]
        );
        assert!(
            sql.iter()
                .all(|s| !s.contains("OWNER") && !s.contains("stair_table_reader"))
        );
    }

    #[test]
    fn operational_audit_binds_owner_table_api_role_signature_and_key() {
        let cols = [
            col("id", LogicalType::BigInt, true),
            col("n", LogicalType::Varchar, true),
        ];
        let key = [ColumnName::new("id")];
        let stmt = audit_operational_relation(&relation(), &cols, &key, &roles());

        assert_eq!(stmt.sql(), AUDIT_OPERATIONAL_RELATION);
        assert_eq!(
            stmt.params(),
            [
                text("stair_lake"),
                text("t_ab"),
                text("stair_owner"),
                text("stair_acme_table_api"),
                text("id bigint not null, n character varying"),
                text("id"),
                // No relay, no writer grant, and no condition on the relay's `SELECT`.
                text(""),
                text(""),
                text("false"),
            ]
        );
    }

    #[test]
    fn a_keyless_operational_relation_has_no_primary_key_and_its_audit_binds_an_empty_one() {
        let cols = [col("note", LogicalType::Varchar, true)];
        let out = render_operational_relation(&relation(), &cols, &[], &roles()).expect("relation");
        let audit = audit_operational_relation(&relation(), &cols, &[], &roles());

        assert_eq!(
            out[0].sql(),
            "CREATE TABLE \"stair_lake\".\"t_ab\" (\"note\" VARCHAR)"
        );
        assert_eq!(audit.params()[4], text("note character varying"));
        assert_eq!(audit.params()[5], text(""));
    }

    #[test]
    fn operational_revoke_leaves_select_with_the_table_api_role() {
        let stmt = render_operational_revoke(&relation(), &roles()).expect("revoke");

        assert_eq!(
            stmt.sql(),
            "REVOKE INSERT, UPDATE, DELETE ON \"stair_lake\".\"t_ab\" FROM \"stair_acme_table_api\""
        );
    }

    #[test]
    fn a_name_that_is_not_plain_is_a_permanent_error_naming_the_object() {
        let bad = OrgRoles {
            writer: "Bad\"role".to_owned(),
            ..roles()
        };
        let schema = PgSchema::public();
        let cases = [
            (
                render_org_database("A").expect_err("db"),
                "identifier: org database",
            ),
            (
                render_org_grants("db", &schema, &bad).expect_err("grants"),
                "identifier: writer role",
            ),
            (
                render_meta(&bad).expect_err("meta"),
                "identifier: writer role",
            ),
        ];

        for (err, object) in cases {
            assert_eq!(err.retry_hint(), RetryHint::Permanent);
            assert_eq!(err.redacted_message(), object);
        }
    }

    #[test]
    fn marker_literal_doubles_a_quote_and_refuses_nul() {
        let out = render_org_marker("db", "stair-org:o'brien").expect("marker");

        assert_eq!(
            out.sql(),
            "COMMENT ON DATABASE \"db\" IS 'stair-org:o''brien'"
        );
        assert!(render_org_marker("db", "a\0b").is_err());
        assert!(render_org_marker("db", "a\\' ; DROP DATABASE x; --").is_err());
    }

    #[test]
    fn binding_insert_binds_hex_relation_version_and_stream() {
        let row = BindingRow {
            relation: relation(),
            table_id: [0xab; 16],
            definition_version: 7,
            stream: Some("s".to_owned()),
        };
        let stmt = render_binding_insert(&row).expect("insert");

        assert_eq!(stmt.param_count(), 4);
        assert_eq!(stmt.params()[0], Param::Text(Some("ab".repeat(16))));
        assert_eq!(
            stmt.params()[1],
            Param::Text(Some("stair_lake.t_ab".to_owned()))
        );
    }

    #[test]
    fn an_org_without_an_egress_role_expects_no_egress_privileges_on_the_meta_schema() {
        let usage = Param::Text(Some("USAGE".to_owned()));
        let none = audit_schema("stair_meta", &roles(), false, None);
        assert_eq!(none.params()[5], Param::Text(Some(String::new())));
        assert_eq!(none.params()[6], Param::Text(Some(String::new())));
        let with = audit_schema("stair_meta", &roles(), false, Some("stair_acme_egress"));
        assert_eq!(with.params()[6], usage);
    }

    #[test]
    fn audits_bind_names_and_never_inline_them() {
        let all = [
            audit_database("db", &roles(), "m", None),
            audit_roles(&roles()),
            audit_schema("stair_lake", &roles(), true, Some("stair_acme_egress")),
            audit_meta(&roles(), Some("stair_acme_egress")),
        ];

        for stmt in &all {
            assert!(!stmt.sql().contains("stair_acme"));
            assert!(stmt.param_count() >= 3);
        }
    }

    #[test]
    fn cdc_meta_splits_the_relay_grants_and_never_lets_it_answer_a_request() {
        let sql = render_cdc_meta("stair_acme_relay").expect("cdc meta");
        let sql = sqls(&sql);
        let grants: Vec<&str> = sql
            .iter()
            .copied()
            .filter(|s| s.starts_with("GRANT"))
            .collect();
        assert_eq!(sql.len(), 9);
        assert!(
            sql[..3]
                .iter()
                .all(|s| s.starts_with("CREATE TABLE IF NOT EXISTS stair_meta.cdc_"))
        );
        assert_eq!(
            sql[3], "ALTER TABLE stair_meta.cdc_request ADD COLUMN IF NOT EXISTS detail text",
            "an org provisioned before the detail column gets it"
        );
        assert!(
            grants.contains(
                &"GRANT SELECT, INSERT ON stair_meta.cdc_request TO \"stair_acme_relay\""
            )
        );
        assert!(grants.contains(
            &"GRANT SELECT, INSERT, UPDATE ON stair_meta.cdc_progress, \
              stair_meta.cdc_table_progress TO \"stair_acme_relay\""
        ));
        assert!(
            grants
                .iter()
                .all(|g| !g.contains("DELETE") && !g.contains("cdc_request, "))
        );
        assert!(render_cdc_meta("Relay;").is_err());
    }

    #[test]
    fn relay_role_logs_in_gets_replication_and_refuses_a_backslash_password() {
        let sql = render_relay_role(
            "stair_acme",
            "stair_acme_relay",
            LoginPassword::Verifier("pw'1"),
        )
        .expect("role");
        assert_eq!(
            sqls(&sql),
            [
                "CREATE ROLE \"stair_acme_relay\" LOGIN PASSWORD 'pw''1'",
                &grant_replication("\"stair_acme_relay\""),
                "GRANT CONNECT ON DATABASE \"stair_acme\" TO \"stair_acme_relay\"",
            ]
        );
        assert!(
            render_relay_role(
                "stair_acme",
                "stair_acme_relay",
                LoginPassword::Verifier("a\\b")
            )
            .is_err()
        );
    }

    #[test]
    fn role_password_plaintext_renders_a_quoted_string_with_quotes_doubled() {
        let password = Secret::new("pw'1".to_owned());
        let plaintext = LoginPassword::Plaintext(&password);

        let create = render_login_role("stair_acme_writer", plaintext, false).expect("create");
        let alter = render_login_role("stair_acme_writer", plaintext, true).expect("alter");

        assert_eq!(
            create.sql(),
            "CREATE ROLE \"stair_acme_writer\" LOGIN PASSWORD 'pw''1'"
        );
        assert_eq!(
            alter.sql(),
            "ALTER ROLE \"stair_acme_writer\" WITH LOGIN PASSWORD 'pw''1'"
        );
    }

    #[test]
    fn role_password_debug_display_and_refusal_never_show_the_value() {
        const MARKER: &str = "marker\\value";
        let password = Secret::new(MARKER.to_owned());
        for case in [
            LoginPassword::Verifier(MARKER),
            LoginPassword::Plaintext(&password),
        ] {
            let refusal =
                render_login_role("stair_acme_writer", case, false).expect_err("backslash");

            for shown in [
                format!("{case:?}"),
                format!("{case}"),
                format!("{refusal:?}"),
                format!("{refusal}"),
            ] {
                assert!(!shown.contains("marker"), "{shown}");
            }
        }
    }

    #[test]
    fn relay_drop_takes_the_grants_before_the_role() {
        let sql = render_relay_drop("stair_acme", "stair_acme_relay").expect("drop");
        let sql = sqls(&sql);
        assert_eq!(sql.len(), 4);
        assert_eq!(
            sql[0],
            "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM \"stair_acme_relay\""
        );
        assert!(sql[1].contains("to_regnamespace('stair_meta')"));
        assert_eq!(
            sql[2],
            "REVOKE ALL ON DATABASE \"stair_acme\" FROM \"stair_acme_relay\""
        );
        assert_eq!(sql[3], "DROP ROLE \"stair_acme_relay\"");
        assert!(render_relay_drop("stair_acme", "Relay;").is_err());
        assert!(render_relay_drop("Db;", "stair_acme_relay").is_err());
    }

    #[test]
    fn publication_lists_tables_explicitly_and_no_statement_covers_every_table() {
        let rel = relation();
        let mut all = vec![render_publication("stair_acme_cdc").expect("create")];
        all.extend(
            render_publish_relation("stair_acme_cdc", &rel, "stair_acme_relay").expect("publish"),
        );
        all.push(render_unpublish_relation("stair_acme_cdc", &rel).expect("unpublish"));
        all.extend(
            render_cdc_off("stair_acme_cdc", "stair_acme_cdc_ins", "stair_acme_slot").expect("off"),
        );
        let sql = sqls(&all);
        assert_eq!(
            sql[0],
            "CREATE PUBLICATION \"stair_acme_cdc\" WITH (publish = 'insert, update, delete, truncate')"
        );
        assert_eq!(
            sql[1..4],
            [
                "ALTER PUBLICATION \"stair_acme_cdc\" ADD TABLE \"stair_lake\".\"t_ab\"",
                "ALTER TABLE \"stair_lake\".\"t_ab\" REPLICA IDENTITY FULL",
                "GRANT SELECT ON \"stair_lake\".\"t_ab\" TO \"stair_acme_relay\"",
            ]
        );
        assert!(
            sql.iter()
                .all(|s| !s.to_ascii_uppercase().contains("FOR ALL"))
        );
        assert!(render_publication("pub lication").is_err());
    }

    #[test]
    fn keyless_publication_is_insert_only_and_its_relation_has_no_replica_identity() {
        let rel = relation();
        let create = render_publication_with("stair_acme_cdc_ins", PUBLISH_INSERT).expect("create");
        let publish =
            render_publish_keyless_relation("stair_acme_cdc_ins", &rel, "stair_acme_relay")
                .expect("publish");
        let off =
            render_cdc_off("stair_acme_cdc", "stair_acme_cdc_ins", "stair_acme_slot").expect("off");

        assert_eq!(
            create.sql(),
            "CREATE PUBLICATION \"stair_acme_cdc_ins\" WITH (publish = 'insert, truncate')"
        );
        assert_eq!(
            sqls(&publish),
            [
                "ALTER PUBLICATION \"stair_acme_cdc_ins\" ADD TABLE \"stair_lake\".\"t_ab\"",
                "GRANT SELECT ON \"stair_lake\".\"t_ab\" TO \"stair_acme_relay\"",
            ]
        );
        assert_eq!(
            sqls(&off[..2]),
            [
                "DROP PUBLICATION IF EXISTS \"stair_acme_cdc\"",
                "DROP PUBLICATION IF EXISTS \"stair_acme_cdc_ins\"",
            ]
        );
    }

    #[test]
    fn keyless_cdc_checks_take_an_empty_key() {
        let cols = [col("at", LogicalType::Timestamp, true)];
        let checks = render_cdc_checks(&relation(), &cols, &[], 2_048, 524_288).expect("checks");

        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].constraint, "stair_cdc_ts_0");
    }

    #[test]
    fn cdc_checks_bound_timestamps_key_columns_and_the_row() {
        let cols = [
            col("id", LogicalType::Varchar, false),
            col("at", LogicalType::Timestamp, true),
            col("doc", LogicalType::Jsonb, true),
        ];
        let checks =
            render_cdc_checks(&relation(), &cols, &[ColumnName::new("id")], 2_048, 524_288)
                .expect("checks");
        let names: Vec<&str> = checks.iter().map(|c| c.constraint.as_str()).collect();
        assert_eq!(
            names,
            ["stair_cdc_ts_1", "stair_cdc_key_0", "stair_cdc_row"]
        );
        assert!(checks[1].add.sql().contains("octet_length(\"id\") <= 2048"));
        assert!(checks[2].add.sql().contains(
            "coalesce(octet_length(\"id\"), 0) + coalesce(octet_length(\"doc\"::text), 0)"
        ));
        assert!(checks.iter().all(|c| c.add.sql().ends_with("NOT VALID")));
        assert_eq!(checks[2].column, None);
        assert_eq!(
            checks[0].validate.sql(),
            "ALTER TABLE \"stair_lake\".\"t_ab\" VALIDATE CONSTRAINT \"stair_cdc_ts_1\""
        );

        // A composite key shares the budget: 6 bytes of JSON escape per byte, per text member.
        let two = [
            col("a", LogicalType::Varchar, false),
            col("b", LogicalType::Varchar, false),
        ];
        let keys = [ColumnName::new("a"), ColumnName::new("b")];
        let checks =
            render_cdc_checks(&relation(), &two, &keys, 2_048, 524_288).expect("composite");
        assert!(
            checks[0].add.sql().contains("<= 167)"),
            "{}",
            checks[0].add.sql()
        );
        let refused =
            render_cdc_checks(&relation(), &two, &keys, 40, 524_288).expect_err("no room");
        assert_eq!(refused.redacted_message(), "cdc key too wide");
    }

    #[test]
    fn operational_audit_tolerates_the_relay_select_only_when_asked() {
        let cols = [col("id", LogicalType::BigInt, false)];
        let key = [ColumnName::new("id")];
        let off = audit_operational_relation(&relation(), &cols, &key, &roles());
        let on = audit_operational_relation_for_relay(
            &relation(),
            &cols,
            &key,
            &roles(),
            "stair_acme_relay",
        );
        assert_eq!(off.params()[6], text(""));
        assert_eq!(on.params()[6], text("stair_acme_relay"));
        assert_eq!(off.params()[..6], on.params()[..6]);
    }
    fn index(columns: &[&str], predicate: &[(&str, IndexValue)]) -> IndexDdl {
        IndexDdl {
            columns: columns.iter().map(|column| (*column).to_owned()).collect(),
            predicate: predicate
                .iter()
                .map(|(column, value)| ((*column).to_owned(), value.clone()))
                .collect(),
        }
    }

    fn sender_indexes() -> Vec<IndexDdl> {
        vec![
            index(&["seq"], &[]),
            index(&["row_key", "seq"], &[("open", IndexValue::Boolean(true))]),
            index(
                &["seq", "event_id"],
                &[("status", IndexValue::Text("received".to_owned()))],
            ),
            index(
                &["updated_at", "event_id"],
                &[("status", IndexValue::Text("sending".to_owned()))],
            ),
        ]
    }

    #[test]
    fn render_indexes_gives_one_create_index_if_not_exists_per_entry() {
        let out = render_indexes(&relation(), &sender_indexes()).expect("indexes");
        let sql = sqls(&out);

        assert_eq!(sql.len(), 4);
        let suffixes = [
            "ON \"stair_lake\".\"t_ab\" (\"seq\")",
            "ON \"stair_lake\".\"t_ab\" (\"row_key\", \"seq\") WHERE \"open\" = true",
            "ON \"stair_lake\".\"t_ab\" (\"seq\", \"event_id\") WHERE \"status\" = 'received'",
            "ON \"stair_lake\".\"t_ab\" (\"updated_at\", \"event_id\") WHERE \"status\" = 'sending'",
        ];
        for (statement, suffix) in sql.iter().zip(suffixes) {
            let name = statement
                .strip_prefix("CREATE INDEX IF NOT EXISTS \"ix_")
                .and_then(|rest| rest.split_once("\" "))
                .expect(statement);
            assert_eq!(name.0.len(), 16, "{statement}");
            assert!(
                name.0
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            );
            assert_eq!(name.1, suffix);
        }
    }

    #[test]
    fn render_indexes_names_follow_the_entry_alone() {
        let one = index(&["seq"], &[]);
        let same = render_indexes(&relation(), &[one.clone(), one.clone()]).expect("twice");
        let other =
            render_indexes(&relation(), &[index(&["seq", "event_id"], &[])]).expect("other");

        assert_eq!(same[0].sql(), same[1].sql());
        assert_ne!(same[0].sql(), other[0].sql());
        assert_eq!(
            render_indexes(&relation(), &[one]).expect("again")[0].sql(),
            same[0].sql()
        );
    }

    #[test]
    fn render_indexes_name_is_sha256_of_the_canonical_entry() {
        let digest = Sha256::digest(b"c3:seq");
        let hex: String = digest
            .iter()
            .take(8)
            .map(|byte| format!("{byte:02x}"))
            .collect();

        let out = render_indexes(&relation(), &[index(&["seq"], &[])]).expect("index");

        assert!(
            out[0].sql().contains(&format!("\"ix_{hex}\"")),
            "{}",
            out[0].sql()
        );
    }

    #[test]
    fn render_indexes_escapes_a_quote_and_refuses_a_bad_identifier() {
        let quoted = index(
            &["status"],
            &[("status", IndexValue::Text("o'x".to_owned()))],
        );
        let out = render_indexes(&relation(), &[quoted]).expect("quoted");
        assert!(
            out[0].sql().ends_with("WHERE \"status\" = 'o''x'"),
            "{}",
            out[0].sql()
        );

        let backslash = index(&["a"], &[("a", IndexValue::Text("a\\b".to_owned()))]);
        assert!(render_indexes(&relation(), &[backslash]).is_err());
        assert!(render_indexes(&relation(), &[index(&["a\"b"], &[])]).is_err());
        assert!(
            render_indexes(
                &relation(),
                &[index(&["a"], &[("a\"b", IndexValue::Integer(1))])]
            )
            .is_err()
        );
        assert!(render_indexes(&relation(), &[index(&[], &[])]).is_err());
    }

    #[test]
    fn render_indexes_renders_an_integer_conjunct_and_no_drop() {
        let out = render_indexes(
            &relation(),
            &[index(&["n"], &[("n", IndexValue::Integer(3))])],
        )
        .expect("integer");

        assert!(
            out[0].sql().ends_with("WHERE \"n\" = 3"),
            "{}",
            out[0].sql()
        );
        assert!(render_indexes(&relation(), &[]).expect("none").is_empty());
    }
}
