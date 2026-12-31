// SPDX-License-Identifier: Apache-2.0
//! `stair_fn` function DDL, stair's own `stair_util.fail` and `stair_util.run_later`, and
//! the org-database secret name (P12.32 § 1.3). No I/O.
//!
//! Every identifier is double-quoted with its quotes doubled. The body is quoted with a
//! dollar tag the body cannot close (D-SF4).

use sha2::{Digest, Sha256};

use crate::ids::{ColumnName, ObjectName};
use crate::secret::SecretName;
use crate::write::{LogicalType, WriteError};

use super::provision::PgRelation;
use super::render::quote_ident;
use super::stmt::Statement;
use super::types::logical_to_ddl;

/// Schema holding every declared function.
pub const FUNCTION_SCHEMA: &str = "stair_fn";

/// Schema of stair's own functions. The function step never drops it (D-SF4).
const UTIL_SCHEMA: &str = "stair_util";

/// Runs one call may schedule with `stair_util.run_later` (P12.46 SA11).
const RUNS_PER_CALL: u32 = 1_000;
/// Bytes of one run's arguments, as `jsonb` text (SA11).
const RUN_ARGS_BYTES: u32 = 64 * 1024;
/// How far ahead a run may be due (SA11).
const RUN_AHEAD: &str = "1 year";
/// Pending function runs of an org (SA11), checked at the first call of a transaction.
const PENDING_RUNS: u32 = 100_000;

const TAG_PREFIX_BYTES: usize = 24;
const TAG_HASH_BYTES: usize = 8;

/// `{prefix}_{hash}`: the org id lowercased with every byte outside `[a-z0-9]`
/// replaced by `_` and cut to 24 bytes, then the first 16 hex digits of the
/// SHA-256 of the org id. At most 41 bytes, so two orgs never share a tag.
pub fn org_tag(org: &str) -> String {
    let prefix: String = org
        .bytes()
        .map(|byte| match byte.to_ascii_lowercase() {
            lower @ (b'a'..=b'z' | b'0'..=b'9') => char::from(lower),
            _ => '_',
        })
        .take(TAG_PREFIX_BYTES)
        .collect();
    let hash = hex(&Sha256::digest(org.as_bytes())[..TAG_HASH_BYTES]);
    format!("{prefix}_{hash}")
}

/// `pg-stair_{org_tag}_table_api`: the secret holding the org's Table API role password.
///
/// # Panics
///
/// Never for an org id of any length: the name is at most 62 bytes of `[a-z0-9_-]`.
pub fn org_db_secret(org: &str) -> SecretName {
    SecretName::parse(&format!("pg-stair_{}_table_api", org_tag(org)))
        .expect("a derived role secret name is valid")
}

/// Postgres volatility of a function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Volatility {
    /// May write.
    Volatile,
    /// Reads only.
    Stable,
    /// Pure.
    Immutable,
}

impl Volatility {
    fn keyword(self) -> &'static str {
        match self {
            Self::Volatile => "VOLATILE",
            Self::Stable => "STABLE",
            Self::Immutable => "IMMUTABLE",
        }
    }

    /// The `pg_proc.provolatile` flag.
    pub fn from_flag(flag: &str) -> Option<Self> {
        match flag {
            "v" => Some(Self::Volatile),
            "s" => Some(Self::Stable),
            "i" => Some(Self::Immutable),
            _ => None,
        }
    }
}

/// A parameter default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefaultDdl {
    /// Required parameter.
    Absent,
    /// `DEFAULT NULL`.
    Null,
    /// `DEFAULT` an escaped string literal that Postgres reads as the parameter's type.
    Literal(String),
}

/// One function parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParamDdl {
    /// Parameter name.
    pub name: ColumnName,
    /// Declared type.
    pub ty: LogicalType,
    /// Declared default.
    pub default: DefaultDdl,
}

/// The `RETURNS` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReturnsDdl {
    /// One value.
    Scalar(LogicalType),
    /// Rows of an Operational relation.
    Setof(PgRelation),
    /// Rows with these columns.
    Table(Vec<(ColumnName, LogicalType)>),
    /// No reply.
    Void,
}

/// One function to create.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionDdlSpec {
    /// Function name inside `stair_fn`.
    pub name: ObjectName,
    /// Parameters in declared order.
    pub params: Vec<ParamDdl>,
    /// Return form.
    pub returns: ReturnsDdl,
    /// Declared volatility.
    pub volatility: Volatility,
    /// Checked body, relations already rewritten.
    pub body: String,
    /// The org's Table API role, the only grantee.
    pub table_api_role: String,
}

impl FunctionDdlSpec {
    /// The comment this function carries (P12.48 PD9): a digest of its DDL and of `columns`,
    /// those of the tables it uses; the relations that its body writes; and those whose rows
    /// it locks, each as `[schema, table]`. It holds no text of the body. `FUNCTION_CATALOG`
    /// reads it.
    pub fn comment(&self, columns: &str, writes: &[PgRelation], locks: &[PgRelation]) -> String {
        let mut digest = Sha256::new();
        // No SQL text holds a NUL, so the parts cannot run into each other.
        for statement in render_function_ddl(self) {
            digest.update(statement.sql());
            digest.update([0]);
        }
        digest.update(columns);
        let pairs = |relations: &[PgRelation]| -> Vec<[String; 2]> {
            relations
                .iter()
                .map(|r| [r.schema.as_str().to_owned(), r.table.as_str().to_owned()])
                .collect()
        };
        serde_json::json!({
            "digest": hex(&digest.finalize()),
            "writes": pairs(writes),
            "locks": pairs(locks),
        })
        .to_string()
    }

    /// `COMMENT ON FUNCTION` with `comment`.
    pub fn render_comment(&self, comment: &str) -> Statement {
        Statement::new(
            format!(
                "COMMENT ON FUNCTION {} IS {}",
                signature(self),
                escaped_literal(comment)
            ),
            Vec::new(),
        )
    }
}

/// `E'...'`: independent of `standard_conforming_strings`.
fn escaped_literal(value: &str) -> String {
    format!("E'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

/// `$stair_fn$ body $stair_fn$`, with the tag extended until neither the body nor the
/// body joined to the closing tag can close the quote early.
fn dollar_quoted(body: &str) -> String {
    let mut tag = FUNCTION_SCHEMA.to_owned();
    while body.contains(&format!("${tag}")) {
        tag.push('x');
    }
    format!("${tag}${body}${tag}$")
}

pub(super) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn signature(spec: &FunctionDdlSpec) -> String {
    let types: Vec<&str> = spec.params.iter().map(|p| logical_to_ddl(p.ty)).collect();
    format!(
        "{}.{}({})",
        quote_ident(FUNCTION_SCHEMA),
        quote_ident(spec.name.as_str()),
        types.join(", ")
    )
}

fn param_def(param: &ParamDdl) -> String {
    let mut def = format!(
        "{} {}",
        quote_ident(param.name.as_str()),
        logical_to_ddl(param.ty)
    );
    match &param.default {
        DefaultDdl::Absent => {}
        DefaultDdl::Null => def.push_str(" DEFAULT NULL"),
        DefaultDdl::Literal(value) => {
            def.push_str(" DEFAULT ");
            def.push_str(&escaped_literal(value));
        }
    }
    def
}

fn returns_clause(returns: &ReturnsDdl) -> String {
    match returns {
        ReturnsDdl::Scalar(ty) => logical_to_ddl(*ty).to_owned(),
        ReturnsDdl::Void => "void".to_owned(),
        ReturnsDdl::Setof(rel) => format!(
            "SETOF {}.{}",
            quote_ident(rel.schema.as_str()),
            quote_ident(rel.table.as_str())
        ),
        ReturnsDdl::Table(columns) => {
            let defs: Vec<String> = columns
                .iter()
                .map(|(name, ty)| format!("{} {}", quote_ident(name.as_str()), logical_to_ddl(*ty)))
                .collect();
            format!("TABLE({})", defs.join(", "))
        }
    }
}

/// `CREATE FUNCTION`, the revoke from `PUBLIC`, and the grant to the Table API role.
pub fn render_function_ddl(spec: &FunctionDdlSpec) -> Vec<Statement> {
    let params: Vec<String> = spec.params.iter().map(param_def).collect();
    let target = signature(spec);
    let name = format!(
        "{}.{}",
        quote_ident(FUNCTION_SCHEMA),
        quote_ident(spec.name.as_str())
    );
    [
        format!(
            "CREATE FUNCTION {name}({}) RETURNS {} LANGUAGE sql {} SECURITY INVOKER \
             SET search_path = pg_catalog AS {}",
            params.join(", "),
            returns_clause(&spec.returns),
            spec.volatility.keyword(),
            dollar_quoted(&spec.body)
        ),
        format!("REVOKE ALL ON FUNCTION {target} FROM PUBLIC"),
        format!(
            "GRANT EXECUTE ON FUNCTION {target} TO {}",
            quote_ident(&spec.table_api_role)
        ),
    ]
    .into_iter()
    .map(|sql| Statement::new(sql, Vec::new()))
    .collect()
}

/// `stair_util.run_later`: one pending `stair_meta.run` row in the caller's transaction
/// (P12.46 SA3), the one statement on that table outside `schedule.rs` (PD1). A broken limit
/// of SA11 raises `P0001`, so the whole function fails.
fn create_run_later(run_later: &str) -> String {
    format!(
        "CREATE OR REPLACE FUNCTION {run_later}(function text, args jsonb, run_at timestamptz, \
         caller text) RETURNS void LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog \
         AS $run_later$\
         DECLARE calls int := \
         coalesce(nullif(current_setting('stair.run_later_calls', true), ''), '0')::int + 1; \
         BEGIN \
         IF calls > {RUNS_PER_CALL} THEN RAISE EXCEPTION USING ERRCODE = 'P0001', \
         MESSAGE = 'run_later: one call may schedule at most {RUNS_PER_CALL} runs'; END IF; \
         IF octet_length(args::text) > {RUN_ARGS_BYTES} THEN RAISE EXCEPTION USING \
         ERRCODE = 'P0001', \
         MESSAGE = 'run_later: the arguments of a run are at most {RUN_ARGS_BYTES} bytes'; END IF; \
         IF NOT isfinite(run_at) OR run_at > now() + interval '{RUN_AHEAD}' THEN \
         RAISE EXCEPTION USING ERRCODE = 'P0001', \
         MESSAGE = 'run_later: run_at is a finite time at most {RUN_AHEAD} ahead'; END IF; \
         IF calls = 1 AND (SELECT count(*) FROM (SELECT FROM stair_meta.run \
         WHERE kind = 'function' AND status = 'pending' AND finished_at IS NULL \
         LIMIT {PENDING_RUNS}) AS pending) >= {PENDING_RUNS} THEN \
         RAISE EXCEPTION USING ERRCODE = 'P0001', \
         MESSAGE = 'run_later: {PENDING_RUNS} function runs are already pending'; END IF; \
         PERFORM set_config('stair.run_later_calls', calls::text, true); \
         INSERT INTO stair_meta.run (kind, name, args, cause, caused_by, asked_by, status, \
         due_at, next_attempt_at) VALUES ('function', function, args, 'function', caller, \
         nullif(current_setting('stair.principal', true), ''), 'pending', run_at, run_at); \
         END$run_later$"
    )
}

/// `stair_fn` closed to `PUBLIC`, then `stair_util.fail`, which raises `P0001`, and
/// `stair_util.run_later`. Only the Table API role may call either (D-SF4).
pub fn render_function_schema(table_api_role: &str) -> Vec<Statement> {
    let schema = quote_ident(FUNCTION_SCHEMA);
    let util = quote_ident(UTIL_SCHEMA);
    let fail = format!("{util}.{}", quote_ident("fail"));
    let run_later = format!("{util}.{}", quote_ident("run_later"));
    let run_later_types = "text, jsonb, timestamptz, text";
    let role = quote_ident(table_api_role);
    [
        format!("CREATE SCHEMA IF NOT EXISTS {schema}"),
        format!("REVOKE ALL ON SCHEMA {schema} FROM PUBLIC"),
        format!("CREATE SCHEMA IF NOT EXISTS {util}"),
        format!(
            "CREATE OR REPLACE FUNCTION {fail}(message text) RETURNS void LANGUAGE plpgsql \
             VOLATILE AS $fail$BEGIN RAISE EXCEPTION USING ERRCODE = 'P0001', \
             MESSAGE = message; END$fail$"
        ),
        format!("REVOKE ALL ON SCHEMA {util} FROM PUBLIC"),
        format!("REVOKE ALL ON FUNCTION {fail}(text) FROM PUBLIC"),
        format!("GRANT USAGE ON SCHEMA {util} TO {role}"),
        format!("GRANT EXECUTE ON FUNCTION {fail}(text) TO {role}"),
        create_run_later(&run_later),
        format!("REVOKE ALL ON FUNCTION {run_later}({run_later_types}) FROM PUBLIC"),
        format!("GRANT EXECUTE ON FUNCTION {run_later}({run_later_types}) TO {role}"),
    ]
    .into_iter()
    .map(|sql| Statement::new(sql, Vec::new()))
    .collect()
}

/// `GRANT USAGE ON SCHEMA stair_fn` to the org's Table API role.
pub fn render_function_schema_grant(table_api_role: &str) -> Statement {
    Statement::new(
        format!(
            "GRANT USAGE ON SCHEMA {} TO {}",
            quote_ident(FUNCTION_SCHEMA),
            quote_ident(table_api_role)
        ),
        Vec::new(),
    )
}

/// The server's own message of a failed statement. For `CREATE FUNCTION` it names the
/// author's own SQL (a missing column, a bad default), never a row.
pub fn server_message(err: &WriteError) -> Option<String> {
    let source = std::error::Error::source(err)?;
    let driver = source.downcast_ref::<tokio_postgres::Error>()?;
    Some(driver.as_db_error()?.message().to_owned())
}

/// One cell per function in `stair_fn`: its schema-qualified, quoted signature.
pub fn render_function_inventory() -> Statement {
    Statement::new(
        "SELECT format('%I.%I(%s)', n.nspname, p.proname, \
         pg_catalog.pg_get_function_identity_arguments(p.oid)) \
         FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace \
         WHERE n.nspname = 'stair_fn' ORDER BY p.oid"
            .to_owned(),
        Vec::new(),
    )
}

/// `DROP FUNCTION` for each signature [`render_function_inventory`] returned.
pub fn render_function_drops(inventory: &[String]) -> Vec<Statement> {
    inventory
        .iter()
        .map(|signature| Statement::new(format!("DROP FUNCTION {signature}"), Vec::new()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres::config::PgSchema;

    fn spec() -> FunctionDdlSpec {
        FunctionDdlSpec {
            name: ObjectName::new("open_orders"),
            params: vec![
                ParamDdl {
                    name: ColumnName::new("customer"),
                    ty: LogicalType::Text,
                    default: DefaultDdl::Absent,
                },
                ParamDdl {
                    name: ColumnName::new("since"),
                    ty: LogicalType::Timestamptz,
                    default: DefaultDdl::Literal("1970-01-01T00:00:00Z".into()),
                },
            ],
            returns: ReturnsDdl::Table(vec![
                (ColumnName::new("id"), LogicalType::BigInt),
                (ColumnName::new("status"), LogicalType::Text),
            ]),
            volatility: Volatility::Stable,
            body: "SELECT 1".into(),
            table_api_role: "stair_acme_table_api".into(),
        }
    }

    #[test]
    fn renders_create_revoke_and_grant() {
        let sql: Vec<String> = render_function_ddl(&spec())
            .iter()
            .map(|s| s.sql().to_owned())
            .collect();
        assert_eq!(
            sql,
            [
                "CREATE FUNCTION \"stair_fn\".\"open_orders\"(\"customer\" TEXT, \"since\" TIMESTAMPTZ DEFAULT E'1970-01-01T00:00:00Z') RETURNS TABLE(\"id\" BIGINT, \"status\" TEXT) LANGUAGE sql STABLE SECURITY INVOKER SET search_path = pg_catalog AS $stair_fn$SELECT 1$stair_fn$",
                "REVOKE ALL ON FUNCTION \"stair_fn\".\"open_orders\"(TEXT, TIMESTAMPTZ) FROM PUBLIC",
                "GRANT EXECUTE ON FUNCTION \"stair_fn\".\"open_orders\"(TEXT, TIMESTAMPTZ) TO \"stair_acme_table_api\"",
            ]
        );
    }

    #[test]
    fn function_schema_adds_stair_util_for_the_table_api_role_only() {
        let sql: Vec<String> = render_function_schema("a\"b")
            .iter()
            .map(|s| s.sql().to_owned())
            .collect();
        assert_eq!(
            sql,
            [
                r#"CREATE SCHEMA IF NOT EXISTS "stair_fn""#,
                r#"REVOKE ALL ON SCHEMA "stair_fn" FROM PUBLIC"#,
                r#"CREATE SCHEMA IF NOT EXISTS "stair_util""#,
                r#"CREATE OR REPLACE FUNCTION "stair_util"."fail"(message text) RETURNS void LANGUAGE plpgsql VOLATILE AS $fail$BEGIN RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = message; END$fail$"#,
                r#"REVOKE ALL ON SCHEMA "stair_util" FROM PUBLIC"#,
                r#"REVOKE ALL ON FUNCTION "stair_util"."fail"(text) FROM PUBLIC"#,
                r#"GRANT USAGE ON SCHEMA "stair_util" TO "a""b""#,
                r#"GRANT EXECUTE ON FUNCTION "stair_util"."fail"(text) TO "a""b""#,
                &create_run_later(r#""stair_util"."run_later""#),
                r#"REVOKE ALL ON FUNCTION "stair_util"."run_later"(text, jsonb, timestamptz, text) FROM PUBLIC"#,
                r#"GRANT EXECUTE ON FUNCTION "stair_util"."run_later"(text, jsonb, timestamptz, text) TO "a""b""#,
            ]
        );
    }

    #[test]
    fn renders_each_return_form() {
        let rel = PgRelation {
            schema: PgSchema::new("public").expect("schema"),
            table: ObjectName::new("t_ab"),
        };
        assert_eq!(returns_clause(&ReturnsDdl::Void), "void");
        assert_eq!(
            returns_clause(&ReturnsDdl::Scalar(LogicalType::BigInt)),
            "BIGINT"
        );
        assert_eq!(
            returns_clause(&ReturnsDdl::Setof(rel)),
            "SETOF \"public\".\"t_ab\""
        );
    }

    #[test]
    fn a_default_cannot_leave_its_literal() {
        assert_eq!(escaped_literal(r"a'b\c"), r"E'a''b\\c'");
        let null = ParamDdl {
            name: ColumnName::new("p"),
            ty: LogicalType::Text,
            default: DefaultDdl::Null,
        };
        assert_eq!(param_def(&null), "\"p\" TEXT DEFAULT NULL");
    }

    #[test]
    fn the_quote_tag_grows_until_the_body_cannot_close_it() {
        assert_eq!(dollar_quoted("x"), "$stair_fn$x$stair_fn$");
        let hostile = "a $stair_fn$; DROP TABLE t; $stair_fn";
        let quoted = dollar_quoted(hostile);
        assert!(quoted.starts_with("$stair_fnx$"), "{quoted}");
        assert_eq!(quoted.matches("$stair_fnx$").count(), 2);
        let tail = dollar_quoted("end$stair_fn");
        assert!(tail.starts_with("$stair_fnx$"), "{tail}");
    }

    #[test]
    fn a_hostile_identifier_cannot_break_out_of_its_quotes() {
        let mut hostile = spec();
        hostile.name = ObjectName::new("a\"; DROP TABLE t; --");
        let create = render_function_ddl(&hostile)[0].sql().to_owned();
        assert!(create.contains("\"a\"\"; DROP TABLE t; --\""), "{create}");
    }

    #[test]
    fn org_tag_is_bounded_plain_and_collision_safe() {
        let tag = org_tag(&"North-West-".repeat(8));
        assert!(tag.len() <= 41, "{tag}");
        assert!(
            tag.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        );
        assert_ne!(org_tag("a-b"), org_tag("a_b"));
    }

    #[test]
    fn the_org_secret_names_the_table_api_role() {
        let name = org_db_secret("acme");
        assert_eq!(
            name.as_str(),
            format!("pg-stair_{}_table_api", org_tag("acme"))
        );
        assert!(org_db_secret(&"x".repeat(500)).as_str().len() <= 128);
    }

    #[test]
    fn a_comment_changes_with_the_ddl_or_a_column_and_holds_no_body() {
        let relation = PgRelation {
            schema: PgSchema::new("public").expect("schema"),
            table: ObjectName::new("t_ab"),
        };
        let writes = std::slice::from_ref(&relation);
        let mut function = spec();
        function.body = "SELECT 'secret'".into();

        let comment = function.comment("1 id bigint", writes, &[]);

        let json: serde_json::Value = serde_json::from_str(&comment).expect("json");
        assert_eq!(json["writes"], serde_json::json!([["public", "t_ab"]]));
        assert_eq!(json["locks"], serde_json::json!([]));
        assert!(!comment.contains("secret"), "{comment}");
        let digest = |comment: String| {
            serde_json::from_str::<serde_json::Value>(&comment).expect("json")["digest"].clone()
        };
        let widened = function.comment("1 id bigint, 1 note text", writes, &[]);
        assert_ne!(digest(widened), json["digest"]);
        function.table_api_role = "another".into();
        let regranted = function.comment("1 id bigint", writes, &[]);
        assert_ne!(digest(regranted), json["digest"]);
    }

    #[test]
    fn a_comment_cannot_leave_its_literal() {
        let sql = spec()
            .render_comment("a'; DROP TABLE t; --")
            .sql()
            .to_owned();
        assert!(sql.ends_with("IS E'a''; DROP TABLE t; --'"), "{sql}");
    }

    #[test]
    fn drops_name_each_inventory_signature() {
        let drops = render_function_drops(&["\"stair_fn\".f(bigint)".to_owned()]);
        assert_eq!(drops[0].sql(), "DROP FUNCTION \"stair_fn\".f(bigint)");
        assert!(render_function_inventory().sql().contains("'stair_fn'"));
    }
}
