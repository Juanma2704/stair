// SPDX-License-Identifier: Apache-2.0
//! The app database login of a project (P13.13): the SQL of its role, its views, the link to the
//! Lake front and the rows that wait for the change log.
//!
//! Names are checked as in [`super::provision`]. A statement that sets a password holds it in its
//! text, so it runs only through `execute_statement`, which logs nothing.

use crate::ids::{ColumnName, ObjectName, OrgId, is_plain_identifier};
use crate::secret::Secret;
use crate::write::{LogicalType, WriteError};

use super::provision::{
    ColumnDdl, LoginPassword, PgRelation, ident, literal, org_tag, plain, qualified, refused, text,
};
use super::stmt::{Param, Statement};
use super::types::logical_to_ddl;

/// Schema of stair's foreign tables and trigger functions.
pub const LINK_SCHEMA: &str = "stair_link";

/// The schema in which the worker finds a Lake table's label.
const FRONT_SCHEMA: &str = "org";

/// The longest canonical key the Lake takes (`stair_codec::MAX_KEY_BYTES`).
const MAX_KEY_BYTES: usize = 2_048;
/// The most a saved row's cells may weigh together: the API's limit for one call.
const MAX_ROW_BYTES: usize = 500_000;
/// Postgres cuts a longer name.
const MAX_NAME_BYTES: usize = 63;

/// The one login of a project, and the project's database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppLogin {
    role: String,
    database: String,
}

impl AppLogin {
    /// The login of `org`. Both names are plain identifiers by construction of [`org_tag`].
    pub fn of(org: &OrgId) -> Self {
        let database = format!("stair_{}", org_tag(org.as_str()));
        Self {
            role: format!("{database}_login"),
            database,
        }
    }

    /// The login that has the role `role`, when the name is a project's login's: what
    /// [`observe_login_roles`] answers.
    pub fn of_role(role: &str) -> Option<Self> {
        let database = role.strip_suffix("_login")?;
        (database.starts_with("stair_") && is_plain_identifier(role)).then(|| Self {
            role: role.to_owned(),
            database: database.to_owned(),
        })
    }

    /// The role's name.
    pub fn role(&self) -> &str {
        &self.role
    }

    /// The project's database.
    pub fn database(&self) -> &str {
        &self.database
    }

    fn quoted_role(&self) -> String {
        format!("\"{}\"", self.role)
    }
}

/// Where the Postgres server reaches the Lake front.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontAddress {
    /// Host name or IP.
    pub host: String,
    /// TCP port.
    pub port: u16,
}

/// One column of a Lake table's key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LakeKeyColumn {
    /// Column name.
    pub name: ColumnName,
    /// The column's id, which the composite key's JSON form holds.
    pub column_id: u32,
}

fn statements(sql: impl IntoIterator<Item = String>) -> Vec<Statement> {
    sql.into_iter().map(plain).collect()
}

/// The role, closed, and the membership that lets the owner end its connections. Runs in the
/// maintenance database.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `owner` is not a plain identifier.
pub fn render_create_login(login: &AppLogin, owner: &str) -> Result<Vec<Statement>, WriteError> {
    let role = login.quoted_role();
    let owner = ident(owner, "identifier: owning role")?;
    Ok(statements([
        format!(
            "CREATE ROLE {role} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION \
             NOBYPASSRLS"
        ),
        format!("GRANT {role} TO {owner} WITH INHERIT TRUE, SET FALSE"),
    ]))
}

/// The login's two rights outside its views. Runs in the project's database.
pub fn render_login_grants(login: &AppLogin) -> Vec<Statement> {
    let role = login.quoted_role();
    statements([
        format!("GRANT CONNECT ON DATABASE \"{}\" TO {role}", login.database),
        format!("GRANT USAGE ON SCHEMA public TO {role}"),
    ])
}

/// The login may not sign in. Its open connections stay until each is ended.
pub fn render_close_login(login: &AppLogin) -> Statement {
    plain(format!("ALTER ROLE {} NOLOGIN", login.quoted_role()))
}

/// Removes what the login set for itself, sets `password` and lets it sign in. One transaction;
/// the last statement answers `clock_timestamp()`.
///
/// # Errors
///
/// A Permanent [`WriteError`] when the password holds a NUL or a backslash.
pub fn render_open_login(
    login: &AppLogin,
    password: LoginPassword<'_>,
) -> Result<Vec<Statement>, WriteError> {
    let role = login.quoted_role();
    let password = literal(password.value(), "identifier: login password")?;
    Ok(statements([
        format!("ALTER ROLE {role} RESET ALL"),
        format!(
            "ALTER ROLE {role} IN DATABASE \"{}\" RESET ALL",
            login.database
        ),
        format!("ALTER ROLE {role} LOGIN PASSWORD {password}"),
        "SELECT clock_timestamp()::text".to_owned(),
    ]))
}

/// One row for each database that holds something of the login: its name (D6). Runs in the
/// maintenance database.
pub fn observe_login_leftovers(login: &AppLogin) -> Statement {
    Statement::new(
        "SELECT DISTINCT d.datname::text FROM pg_catalog.pg_shdepend s \
         JOIN pg_catalog.pg_database d ON d.oid = s.dbid \
         JOIN pg_catalog.pg_roles r ON r.oid = s.refobjid \
         WHERE s.refclassid = 'pg_catalog.pg_authid'::pg_catalog.regclass \
           AND r.rolname = $1::text ORDER BY 1"
            .to_owned(),
        vec![text(login.role())],
    )
}

/// Drops what the login owns and takes its rights, in the database that this runs in.
pub fn render_drop_owned(login: &AppLogin) -> Statement {
    plain(format!("DROP OWNED BY {}", login.quoted_role()))
}

/// Drops the role, after its database is dropped and [`render_drop_owned`] ran in each
/// database of [`observe_login_leftovers`].
pub fn render_drop_login(login: &AppLogin) -> Statement {
    plain(format!("DROP ROLE IF EXISTS {}", login.quoted_role()))
}

/// One cell: `t` when the login holds both rights of [`render_login_grants`], else `f`. A right
/// that it has only through `PUBLIC` does not count. Runs in the project's database.
pub fn observe_login_grants(login: &AppLogin) -> Statement {
    Statement::new(
        "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_database d \
             CROSS JOIN LATERAL pg_catalog.aclexplode(d.datacl) AS a \
             JOIN pg_catalog.pg_roles r ON r.oid = a.grantee \
             WHERE d.datname = current_database() AND r.rolname = $1::text \
               AND a.privilege_type = 'CONNECT') \
           AND EXISTS (SELECT 1 FROM pg_catalog.pg_namespace n \
             CROSS JOIN LATERAL pg_catalog.aclexplode(n.nspacl) AS a \
             JOIN pg_catalog.pg_roles r ON r.oid = a.grantee \
             WHERE n.nspname = 'public' AND r.rolname = $1::text AND a.privilege_type = 'USAGE') \
         THEN 't' ELSE 'f' END"
            .to_owned(),
        vec![text(login.role())],
    )
}

/// Closes a new project database to every role but its owner, before it gets its name (DL-4).
///
/// # Errors
///
/// A Permanent [`WriteError`] when `database` is not a plain identifier.
pub fn render_close_database(database: &str) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "REVOKE CONNECT, TEMPORARY ON DATABASE {} FROM PUBLIC",
        ident(database, "identifier: org database")?
    )))
}

/// One cell: `absent`, `closed` or `open`.
pub fn observe_login(login: &AppLogin) -> Statement {
    Statement::new(
        "SELECT coalesce(min(CASE WHEN rolcanlogin THEN 'open' ELSE 'closed' END), 'absent') \
         FROM pg_catalog.pg_roles WHERE rolname = $1::text"
            .to_owned(),
        vec![text(login.role())],
    )
}

/// Whether the row `d` of `pg_database` is a hosted vendor's own, which the operator cannot
/// close: exactly these pairs of name and owner (D1). Supabase's `postgres` is not one, whoever
/// owns it.
macro_rules! vendors_own {
    () => {
        "((d.datname::text, pg_catalog.pg_get_userbyid(d.datdba)::text) IN \
          (('postgres', 'cloud_admin'), ('template1', 'cloud_admin'), \
           ('template1', 'supabase_admin')))"
    };
}

/// One cell: `t` when `template1` is a vendor's own. A login may then hold a session in it, which
/// stops `CREATE DATABASE` from it, so project databases are made from `template0`.
pub fn observe_vendor_template1() -> Statement {
    plain(
        concat!(
            "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_database d \
             WHERE d.datname = 'template1' AND ",
            vendors_own!(),
            ") THEN 't' ELSE 'f' END"
        )
        .to_owned(),
    )
}

/// One row for each database, other than the login's own, that takes connections and gives
/// `CONNECT` to `PUBLIC`, so the login could connect to it (D1). By name. The second cell is `t`
/// when the database is a vendor's own. Such a database is listed only when stair uses it: it is
/// the one this runs in, the maintenance database, or it has the name `catalog` of the catalog's
/// database (PD11). The lock of a password change and the controller's lock are there.
pub fn observe_open_databases(login: &AppLogin, catalog: Option<&str>) -> Statement {
    Statement::new(
        concat!(
            "SELECT d.datname::text, CASE WHEN ",
            vendors_own!(),
            " THEN 't' ELSE 'f' END \
             FROM pg_catalog.pg_database d \
             WHERE d.datallowconn AND d.datname <> $1::text \
               AND (NOT ",
            vendors_own!(),
            " OR d.datname = current_database() OR d.datname = $2::text) \
               AND EXISTS (SELECT 1 FROM pg_catalog.aclexplode(\
                 coalesce(d.datacl, pg_catalog.acldefault('d', d.datdba))) AS a \
                 WHERE a.grantee = 0 AND a.privilege_type = 'CONNECT') \
             ORDER BY d.datname"
        )
        .to_owned(),
        // No database has an empty name.
        vec![text(login.database()), text(catalog.unwrap_or_default())],
    )
}

/// Waits for the lock under which the login changes, and holds it until the session closes. It
/// is taken in the maintenance database, to which no login connects (PD4).
pub fn lock_login(login: &AppLogin) -> Statement {
    Statement::new(
        "SELECT pg_catalog.pg_advisory_lock(pg_catalog.hashtext($1::text))".to_owned(),
        vec![text(login.role())],
    )
}

/// One row for each role of the server whose name is that of a project's login:
/// `stair_{tag}_login`, the tag ending in the 16 hex digits of [`org_tag`].
pub fn observe_login_roles() -> Statement {
    plain(
        "SELECT rolname::text FROM pg_catalog.pg_roles \
         WHERE rolname ~ '^stair_[a-z0-9_]*_[0-9a-f]{16}_login$' ORDER BY rolname"
            .to_owned(),
    )
}

/// One row for each connection of the login: its process id.
pub fn observe_login_connections(login: &AppLogin) -> Statement {
    Statement::new(
        "SELECT pid::text FROM pg_catalog.pg_stat_activity WHERE usename = $1::text".to_owned(),
        vec![text(login.role())],
    )
}

/// Ends one connection. One statement each, so that a refusal stops no other.
pub fn render_end_connection(pid: i32) -> Statement {
    Statement::new(
        "SELECT pg_catalog.pg_terminate_backend($1::bigint::integer)::text".to_owned(),
        vec![Param::BigInt(i64::from(pid))],
    )
}

fn public_name(label: &ObjectName) -> Result<String, WriteError> {
    Ok(format!(
        "public.{}",
        ident(label.as_str(), "identifier: table label")?
    ))
}

fn link_name(label: &ObjectName) -> Result<String, WriteError> {
    Ok(format!(
        "{LINK_SCHEMA}.{}",
        ident(label.as_str(), "identifier: table label")?
    ))
}

fn column_list(columns: &[ColumnDdl]) -> Result<Vec<String>, WriteError> {
    columns
        .iter()
        .map(|col| ident(col.name.as_str(), "identifier: column"))
        .collect()
}

/// `CREATE OR REPLACE VIEW` with the owner's rights, and the login's rights on it alone.
fn view(
    login: &AppLogin,
    name: &str,
    columns: &[ColumnDdl],
    source: &str,
    privileges: &str,
) -> Result<Vec<Statement>, WriteError> {
    let role = login.quoted_role();
    let columns = column_list(columns)?.join(", ");
    Ok(statements([
        format!("CREATE OR REPLACE VIEW {name} AS SELECT {columns} FROM {source}"),
        format!("REVOKE ALL ON {name} FROM PUBLIC, {role}"),
        format!("GRANT {privileges} ON {name} TO {role}"),
    ]))
}

/// The view of an Operational table. A retired one (`takes_writes` false) is read only.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_table_view(
    login: &AppLogin,
    label: &ObjectName,
    relation: &PgRelation,
    columns: &[ColumnDdl],
    takes_writes: bool,
) -> Result<Vec<Statement>, WriteError> {
    let privileges = if takes_writes {
        "SELECT, INSERT, UPDATE, DELETE"
    } else {
        "SELECT"
    };
    view(
        login,
        &public_name(label)?,
        columns,
        &qualified(relation)?,
        privileges,
    )
}

/// The view of a Lake table or a materialized view, over its foreign table. Read only until
/// [`render_lake_inserts`] runs.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_lake_view(
    login: &AppLogin,
    label: &ObjectName,
    columns: &[ColumnDdl],
) -> Result<Vec<Statement>, WriteError> {
    view(
        login,
        &public_name(label)?,
        columns,
        &link_name(label)?,
        "SELECT",
    )
}

/// Takes the writes on a view away, before a retirement's cut.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `label` is not a plain identifier.
pub fn render_revoke_writes(login: &AppLogin, label: &ObjectName) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "REVOKE INSERT, UPDATE, DELETE ON {} FROM {}",
        public_name(label)?,
        login.quoted_role()
    )))
}

/// A wait of at most one second, then the lock that a change of a Lake table's objects takes
/// first. Waits for every transaction that used the view. In the caller's transaction.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `label` is not a plain identifier.
pub fn render_lock_view(label: &ObjectName) -> Result<Vec<Statement>, WriteError> {
    let name = public_name(label)?;
    let lock = plain(format!("LOCK TABLE {name} IN ACCESS EXCLUSIVE MODE"));
    Ok(vec![render_lock_wait(), lock])
}

/// A wait of at most one second for each lock of the caller's transaction.
pub fn render_lock_wait() -> Statement {
    plain("SET LOCAL lock_timeout = '1s'".to_owned())
}

fn foreign_column(column: &ColumnDdl) -> Result<String, WriteError> {
    let name = ident(column.name.as_str(), "identifier: column")?;
    let collate = match column.ty {
        LogicalType::Text | LogicalType::Varchar => {
            format!(" COLLATE {LINK_SCHEMA}.lake")
        }
        _ => String::new(),
    };
    Ok(format!("{name} {}{collate}", logical_to_ddl(column.ty)))
}

/// The foreign table of a Lake table or a materialized view.
///
/// # Errors
///
/// A Permanent [`WriteError`] naming the first name that is not a plain identifier.
pub fn render_foreign_table(
    label: &ObjectName,
    columns: &[ColumnDdl],
) -> Result<Statement, WriteError> {
    let columns = columns
        .iter()
        .map(foreign_column)
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    Ok(plain(format!(
        "CREATE FOREIGN TABLE {} ({columns}) SERVER {LINK_SCHEMA} \
         OPTIONS (schema_name '{FRONT_SCHEMA}', table_name {})",
        link_name(label)?,
        literal(label.as_str(), "identifier: table label")?
    )))
}

/// Columns that a Lake table gained at its end.
///
/// # Errors
///
/// A Permanent [`WriteError`] for an empty list or a name that is not a plain identifier.
pub fn render_add_foreign_columns(
    label: &ObjectName,
    columns: &[ColumnDdl],
) -> Result<Statement, WriteError> {
    if columns.is_empty() {
        return Err(refused("additive columns"));
    }
    let adds = columns
        .iter()
        .map(|col| Ok(format!("ADD COLUMN {}", foreign_column(col)?)))
        .collect::<Result<Vec<_>, WriteError>>()?
        .join(", ");
    Ok(plain(format!(
        "ALTER FOREIGN TABLE {} {adds}",
        link_name(label)?
    )))
}

/// The trigger function of a table. A label too long to prefix gives its table id instead,
/// because Postgres would cut the name and two tables could share it.
fn put_function(label: &ObjectName, table_id: [u8; 16]) -> Result<String, WriteError> {
    ident(label.as_str(), "identifier: table label")?;
    let mut name = format!("put_{}", label.as_str());
    if name.len() > MAX_NAME_BYTES {
        // No label starts with `_`, so this is no other table's name.
        name = format!("put__{}", hex(table_id));
    }
    Ok(format!("{LINK_SCHEMA}.\"{name}\""))
}

fn hex(bytes: [u8; 16]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn raise(condition: String, code: &str, message: String) -> String {
    format!(
        "  IF {condition} THEN RAISE EXCEPTION USING ERRCODE = '{code}', MESSAGE = '{message}'; END IF;\n"
    )
}

/// The checks of the trigger: what the change log would refuse later, when nobody is there to
/// tell.
fn put_checks(columns: &[ColumnDdl], key: &[LakeKeyColumn]) -> Result<String, WriteError> {
    let mut checks = String::new();
    for col in columns {
        let name = col.name.as_str();
        let new = format!("NEW.{}", ident(name, "identifier: column")?);
        let is_key = key.iter().any(|k| k.name == col.name);
        if is_key || !col.nullable {
            checks += &raise(
                format!("{new} IS NULL"),
                "23502",
                format!("column \"{name}\" of a Lake table must not be null"),
            );
        }
        match col.ty {
            LogicalType::Varchar | LogicalType::Text if is_key => {
                checks += &raise(
                    format!("{new} = ''"),
                    "23514",
                    format!("key column \"{name}\" of a Lake table must not be empty"),
                );
            }
            LogicalType::Timestamp | LogicalType::Timestamptz => {
                let zone = if col.ty == LogicalType::Timestamptz {
                    "+00"
                } else {
                    ""
                };
                let ty = logical_to_ddl(col.ty);
                checks += &raise(
                    format!(
                        "NOT ({new} >= {ty} '0001-01-01 00:00:00{zone}' \
                         AND {new} <= {ty} '9999-12-31 23:59:59.999999{zone}')"
                    ),
                    "22008",
                    format!("column \"{name}\" of a Lake table takes the years 1 to 9999"),
                );
            }
            LogicalType::Bytea => {
                checks += &raise(
                    format!("{new} IS NOT NULL"),
                    "0A000",
                    format!("column \"{name}\" of a Lake table is read only: bytea"),
                );
            }
            LogicalType::Jsonb => return Err(refused("lake column type")),
            _ => {}
        }
    }
    if let Some(bytes) = key_bytes(columns, key)? {
        checks += &raise(
            format!("{bytes} > {MAX_KEY_BYTES}"),
            "54000",
            format!("the key of a Lake row is longer than {MAX_KEY_BYTES} bytes"),
        );
    }
    Ok(checks)
}

/// The length of the canonical key of `NEW`, as `canonical_key` of the Lake codec writes it: the
/// bare text of a single column, else `{"<id>":<value>,…}`. `None` for a table without a key.
fn key_bytes(columns: &[ColumnDdl], key: &[LakeKeyColumn]) -> Result<Option<String>, WriteError> {
    let mut members = Vec::with_capacity(key.len());
    for part in key {
        let col = columns
            .iter()
            .find(|col| col.name == part.name)
            .ok_or_else(|| refused("identifier: key column"))?;
        let new = format!(
            "NEW.{}",
            ident(col.name.as_str(), "identifier: key column")?
        );
        let value = match col.ty {
            LogicalType::Varchar | LogicalType::Text => {
                if key.len() == 1 {
                    format!("octet_length({new}::text)")
                } else {
                    format!("octet_length(to_json({new}::text)::text)")
                }
            }
            // `"YYYY-MM-DDTHH:MM:SS.ffffff"`, and a `Z`.
            LogicalType::Timestamp => "28".to_owned(),
            LogicalType::Timestamptz => "29".to_owned(),
            _ => format!("length({new}::text)"),
        };
        // `"<id>":` before the value.
        members.push((part.column_id.to_string().len() + 3, value));
    }
    if members.is_empty() {
        return Ok(None);
    }
    if let [(_, value)] = members.as_slice() {
        return Ok(Some(value.clone()));
    }
    // Both braces and the commas between members.
    let fixed = members.len() + 1 + members.iter().map(|(name, _)| name).sum::<usize>();
    let values: Vec<String> = members.into_iter().map(|(_, value)| value).collect();
    Ok(Some(format!("{fixed} + {}", values.join(" + "))))
}

/// Lets the login add rows to a Lake table: the trigger function, which saves each row in the
/// app's transaction, the trigger, the rule that makes Postgres refuse `ON CONFLICT`, and the
/// grant. `columns` are all of the table's, in its order. Repeats over itself.
///
/// # Errors
///
/// A Permanent [`WriteError`] for a name that is not a plain identifier, a key column that is not
/// among `columns`, or a column type that the Lake has none of.
pub fn render_lake_inserts(
    login: &AppLogin,
    label: &ObjectName,
    table_id: [u8; 16],
    columns: &[ColumnDdl],
    key: &[LakeKeyColumn],
) -> Result<Vec<Statement>, WriteError> {
    let view = public_name(label)?;
    let function = put_function(label, table_id)?;
    let cells = columns
        .iter()
        .map(|col| {
            let new = format!(
                "NEW.{}::text",
                ident(col.name.as_str(), "identifier: column")?
            );
            Ok(match col.ty {
                // `true` and `false` are saved as `t` and `f`.
                LogicalType::Boolean => format!("left({new}, 1)"),
                _ => new,
            })
        })
        .collect::<Result<Vec<_>, WriteError>>()?
        .join(", ");
    let mut checks = put_checks(columns, key)?;
    checks += &raise(
        format!("octet_length(array_to_string(cells, '')) > {MAX_ROW_BYTES}"),
        "54000",
        format!("a Lake row is larger than {MAX_ROW_BYTES} bytes"),
    );
    let table = hex(table_id);
    Ok(statements([
        format!(
            "CREATE OR REPLACE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql \
             SECURITY DEFINER SET search_path = pg_catalog SET timezone = 'UTC' \
             SET datestyle = 'ISO' SET extra_float_digits = '1' AS $stair$\n\
             DECLARE cells text[] := ARRAY[{cells}];\n\
             BEGIN\n\
             {checks}  \
             INSERT INTO stair_meta.saved_row (table_id, cells) \
             VALUES (decode('{table}', 'hex'), cells);\n  \
             RETURN NEW;\n\
             END $stair$"
        ),
        format!("REVOKE ALL ON FUNCTION {function}() FROM PUBLIC"),
        format!(
            "CREATE OR REPLACE TRIGGER stair_put INSTEAD OF INSERT ON {view} \
             FOR EACH ROW EXECUTE FUNCTION {function}()"
        ),
        format!("CREATE OR REPLACE RULE stair_no_conflict AS ON UPDATE TO {view} DO ALSO NOTHING"),
        format!("GRANT INSERT ON {view} TO {}", login.quoted_role()),
    ]))
}

/// Drops the view of an Operational table. A trigger and a rule on a view go with it.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `label` is not a plain identifier.
pub fn render_drop_view(label: &ObjectName) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "DROP VIEW IF EXISTS {}",
        public_name(label)?
    )))
}

/// Drops the view of a Lake table or a materialized view, its trigger function and its foreign
/// table, in one transaction.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `label` is not a plain identifier.
pub fn render_drop_lake(
    label: &ObjectName,
    table_id: [u8; 16],
) -> Result<Vec<Statement>, WriteError> {
    let mut sql = vec![render_drop_view(label)?];
    sql.extend(statements([
        format!(
            "DROP FUNCTION IF EXISTS {}()",
            put_function(label, table_id)?
        ),
        format!("DROP FOREIGN TABLE IF EXISTS {}", link_name(label)?),
    ]));
    Ok(sql)
}

/// `postgres_fdw`. Installing it needs a superuser, or a server that trusts it.
pub fn render_link_extension() -> Statement {
    plain("CREATE EXTENSION IF NOT EXISTS postgres_fdw".to_owned())
}

/// The schema of the link. No role but the owner has a right on it.
pub fn render_link_schema() -> Statement {
    plain(format!("CREATE SCHEMA {LINK_SCHEMA}"))
}

/// The collation of Lake text: by code point, with the case of every letter.
pub fn render_link_collation() -> Statement {
    plain(format!(
        "CREATE COLLATION {LINK_SCHEMA}.lake (provider = libc, locale = 'C.UTF-8')"
    ))
}

/// The foreign server of the Lake front, over TLS bound to the password.
///
/// # Errors
///
/// A Permanent [`WriteError`] when the host holds a NUL or a backslash.
pub fn render_link_server(front: &FrontAddress) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "CREATE SERVER {LINK_SCHEMA} FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host {}, \
         port '{}', dbname 'lake', sslmode 'require', channel_binding 'require', \
         connect_timeout '5', updatable 'false', fetch_size '1000')",
        literal(&front.host, "identifier: front host")?,
        front.port
    )))
}

/// The front's address changed.
///
/// # Errors
///
/// A Permanent [`WriteError`] when the host holds a NUL or a backslash.
pub fn render_alter_link_server(front: &FrontAddress) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "ALTER SERVER {LINK_SCHEMA} OPTIONS (SET host {}, SET port '{}')",
        literal(&front.host, "identifier: front host")?,
        front.port
    )))
}

/// The owner's user mapping: the project's id and its query token.
///
/// # Errors
///
/// A Permanent [`WriteError`] when a name or the token cannot be quoted.
pub fn render_link_mapping(
    owner: &str,
    org: &OrgId,
    token: &Secret<String>,
) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "CREATE USER MAPPING FOR {} SERVER {LINK_SCHEMA} OPTIONS (user {}, password {})",
        ident(owner, "identifier: owning role")?,
        literal(org.as_str(), "identifier: org")?,
        literal(token.expose(), "identifier: query token")?
    )))
}

/// Gives the mapping the project's token of today, after a `rekey`.
///
/// # Errors
///
/// As [`render_link_mapping`].
pub fn render_alter_link_mapping(
    owner: &str,
    token: &Secret<String>,
) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "ALTER USER MAPPING FOR {} SERVER {LINK_SCHEMA} OPTIONS (SET password {})",
        ident(owner, "identifier: owning role")?,
        literal(token.expose(), "identifier: query token")?
    )))
}

/// Drops the mapping, the server, the collation and the schema, once no table uses them.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `owner` is not a plain identifier.
pub fn render_drop_link(owner: &str) -> Result<Vec<Statement>, WriteError> {
    let owner = ident(owner, "identifier: owning role")?;
    Ok(statements([
        format!("DROP USER MAPPING IF EXISTS FOR {owner} SERVER {LINK_SCHEMA}"),
        format!("DROP SERVER IF EXISTS {LINK_SCHEMA}"),
        format!("DROP COLLATION IF EXISTS {LINK_SCHEMA}.lake"),
        format!("DROP SCHEMA IF EXISTS {LINK_SCHEMA}"),
    ]))
}

/// One row of six cells on what the link has, as the owning role reads it: `t` or `f` for the
/// schema and for the collation; the server's host and port; the mapping's user name; and `t`
/// when the mapping holds `token`. A part that is missing gives `f` or an empty cell.
pub fn observe_link(token: &Secret<String>) -> Statement {
    Statement::new(
        "SELECT \
           CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'stair_link') \
             THEN 't' ELSE 'f' END, \
           CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_collation c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.collnamespace \
             WHERE n.nspname = 'stair_link' AND c.collname = 'lake') THEN 't' ELSE 'f' END, \
           coalesce(min(o.option_value) FILTER (WHERE o.option_name = 'host'), ''), \
           coalesce(min(o.option_value) FILTER (WHERE o.option_name = 'port'), ''), \
           coalesce(min(m.option_value) FILTER (WHERE m.option_name = 'user'), ''), \
           CASE WHEN bool_or(m.option_name = 'password' AND m.option_value = $1::text) \
             THEN 't' ELSE 'f' END \
         FROM (SELECT) AS one \
         LEFT JOIN pg_catalog.pg_foreign_server s ON s.srvname = 'stair_link' \
         LEFT JOIN LATERAL pg_catalog.pg_options_to_table(s.srvoptions) o ON true \
         LEFT JOIN pg_catalog.pg_user_mappings u \
           ON u.srvid = s.oid AND u.usename = current_user \
         LEFT JOIN LATERAL pg_catalog.pg_options_to_table(u.umoptions) m ON true"
            .to_owned(),
        vec![text(token.expose().as_str())],
    )
}

/// One row for each relation in `public`: its name, its `relkind`, and the login's privileges
/// on it, sorted and joined by commas. stair's views are those with a privilege; any other row
/// is a name that is taken.
pub fn observe_public_relations(login: &AppLogin) -> Statement {
    Statement::new(
        "SELECT c.relname::text, c.relkind::text, coalesce((SELECT string_agg(a.privilege_type, \
         ',' ORDER BY a.privilege_type) FROM pg_catalog.aclexplode(c.relacl) AS a \
         JOIN pg_catalog.pg_roles r ON r.oid = a.grantee WHERE r.rolname = $1::text), '') \
         FROM pg_catalog.pg_class c WHERE c.relnamespace = 'public'::regnamespace \
         ORDER BY c.relname"
            .to_owned(),
        vec![text(login.role())],
    )
}

/// What the comment of each of stair's views in `public` begins with; the table id follows.
const VIEW_MARK: &str = "stair table ";

/// Says which table a view shows, so that a purge, a retirement and a later apply find it by
/// the table and not by a name that another table may have by then.
///
/// # Errors
///
/// A Permanent [`WriteError`] when `label` is not a plain identifier.
pub fn render_mark_view(label: &ObjectName, table_id: [u8; 16]) -> Result<Statement, WriteError> {
    Ok(plain(format!(
        "COMMENT ON VIEW {} IS '{VIEW_MARK}{}'",
        public_name(label)?,
        hex(table_id)
    )))
}

/// One row for each of stair's views in `public`: its name, and its table's id in hex.
pub fn observe_view_marks() -> Statement {
    plain(format!(
        "SELECT c.relname::text, substr(d.description, {}) \
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_description d ON d.objoid = c.oid \
           AND d.classoid = 'pg_catalog.pg_class'::regclass AND d.objsubid = 0 \
         WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'v' \
           AND d.description LIKE '{VIEW_MARK}%' \
         ORDER BY c.relname",
        VIEW_MARK.len() + 1
    ))
}

/// One row for each column of each view and foreign table of `schema` (`public` or
/// [`LINK_SCHEMA`]), in order: relation, column, type and collation name (empty for none).
pub fn observe_columns(schema: &str) -> Statement {
    Statement::new(
        "SELECT c.relname::text, a.attname::text, \
         pg_catalog.format_type(a.atttypid, a.atttypmod), coalesce(l.collname::text, '') \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 \
           AND NOT a.attisdropped \
         LEFT JOIN pg_catalog.pg_collation l ON l.oid = a.attcollation \
         WHERE n.nspname = $1::text AND c.relkind IN ('v', 'f') \
         ORDER BY c.relname, a.attnum"
            .to_owned(),
        vec![text(schema)],
    )
}

/// `stair_meta.saved_row`: the new Lake rows that wait for the change log. Part of
/// [`super::provision::render_meta`].
///
/// # Errors
///
/// A Permanent [`WriteError`] when `writer` is not a plain identifier.
pub fn render_saved_row(writer: &str) -> Result<Vec<Statement>, WriteError> {
    let writer = ident(writer, "identifier: writer role")?;
    Ok(statements([
        "CREATE TABLE IF NOT EXISTS stair_meta.saved_row (\
         id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, \
         table_id bytea NOT NULL, \
         cells text[] NOT NULL, \
         refused text)"
            .to_owned(),
        // Not `CREATE INDEX IF NOT EXISTS`: that takes its lock before it looks, so each apply
        // would wait for every transaction of the app that added a Lake row.
        "DO $$ BEGIN IF pg_catalog.to_regclass('stair_meta.saved_row_table') IS NULL THEN \
         CREATE INDEX saved_row_table ON stair_meta.saved_row (table_id, id) \
         WHERE refused IS NULL; END IF; END $$"
            .to_owned(),
        format!("GRANT SELECT, DELETE ON stair_meta.saved_row TO {writer}"),
        format!("GRANT UPDATE (refused) ON stair_meta.saved_row TO {writer}"),
    ]))
}

/// Deletes the saved rows of a retired or purged table.
pub fn render_delete_saved_rows(table_id: [u8; 16]) -> Statement {
    Statement::new(
        "DELETE FROM stair_meta.saved_row WHERE table_id = decode($1::text, 'hex')".to_owned(),
        vec![text(hex(table_id))],
    )
}

/// One row of two cells: the rows that wait and the rows that were refused.
pub fn observe_saved_rows() -> Statement {
    plain(
        "SELECT count(*) FILTER (WHERE refused IS NULL)::text, \
         count(*) FILTER (WHERE refused IS NOT NULL)::text FROM stair_meta.saved_row"
            .to_owned(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn login() -> AppLogin {
        AppLogin::of(&OrgId::new("Acme Co"))
    }

    fn col(name: &str, ty: LogicalType, nullable: bool) -> ColumnDdl {
        ColumnDdl {
            name: ColumnName::new(name),
            ty,
            nullable,
        }
    }

    fn key(name: &str, column_id: u32) -> LakeKeyColumn {
        LakeKeyColumn {
            name: ColumnName::new(name),
            column_id,
        }
    }

    #[test]
    fn p1313_names_come_from_the_org_tag_and_fit_postgres() {
        let long = AppLogin::of(&OrgId::new("x".repeat(200)));
        assert!(long.role().len() <= MAX_NAME_BYTES);
        assert_eq!(long.role(), format!("{}_login", long.database()));
        assert!(login().database().starts_with("stair_acme_co_"));
    }

    #[test]
    fn p1313_a_login_is_found_by_its_role_name_only() {
        let made = login();
        assert_eq!(AppLogin::of_role(made.role()), Some(made));
        assert_eq!(AppLogin::of_role("stair_acme_writer"), None);
        assert_eq!(AppLogin::of_role("other_login"), None);
        assert_eq!(AppLogin::of_role("stair_a\"; --_login"), None);
    }

    #[test]
    fn p1313_a_bad_name_or_password_reaches_no_statement() {
        let label = ObjectName::new("a\"; DROP TABLE t; --");
        assert!(render_drop_view(&label).is_err());
        assert!(render_create_login(&login(), "o\"").is_err());
        assert!(render_open_login(&login(), LoginPassword::Verifier("a\\'")).is_err());
        let front = FrontAddress {
            host: "h\\".to_owned(),
            port: 1,
        };
        assert!(render_link_server(&front).is_err());
    }

    #[test]
    fn p1313_two_long_labels_get_two_trigger_functions() {
        let label = ObjectName::new("a".repeat(63));
        let first = put_function(&label, [1; 16]).expect("first");
        let second = put_function(&label, [2; 16]).expect("second");
        assert_ne!(first, second);
        assert!(first.len() <= LINK_SCHEMA.len() + 3 + MAX_NAME_BYTES);
    }

    #[test]
    fn p1313_the_key_is_checked_as_a_whole() {
        let cols = [
            col("a", LogicalType::Text, false),
            col("b", LogicalType::BigInt, false),
        ];
        let one = key_bytes(&cols, &[key("a", 1)]).expect("one");
        assert_eq!(one.as_deref(), Some("octet_length(NEW.\"a\"::text)"));
        // `{"1":` + value + `,"12":` + value + `}`.
        let two = key_bytes(&cols, &[key("a", 1), key("b", 12)]).expect("two");
        assert_eq!(
            two.as_deref(),
            Some("12 + octet_length(to_json(NEW.\"a\"::text)::text) + length(NEW.\"b\"::text)")
        );
        assert_eq!(key_bytes(&cols, &[]).expect("no key"), None);
        assert!(key_bytes(&cols, &[key("c", 3)]).is_err());
    }
}
