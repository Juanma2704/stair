// SPDX-License-Identifier: Apache-2.0
//! The calls a function body may make (P12.32 PD5, D-SF2; P19.3 AM-2, PD7, AM-11): `pg_catalog`
//! built-ins and stair's own `stair_util.fail` and `stair_util.run_later`.
//!
//! One list for the controller's body check and the TypeScript compiler, which reads it through
//! the SDK core. A built-in is allowed when its name, unqualified or `pg_catalog.`-qualified, is
//! listed. The two `stair_util` calls are listed qualified; the body check decides their
//! arguments.
//!
//! The list holds no function that takes a SQL string, a relation or sequence name, a
//! setting, a sleep, a lock, a large object, a file or a backend.

/// Sorted, so a lookup is a binary search.
pub const FUNCTION_ALLOWLIST: &[&str] = &[
    "abs",
    "age",
    "array_agg",
    "array_append",
    "array_cat",
    "array_length",
    "array_to_string",
    "avg",
    "bool_and",
    "bool_or",
    "btrim",
    "cardinality",
    "ceil",
    "ceiling",
    "char_length",
    "coalesce",
    "concat",
    "concat_ws",
    "count",
    "date_part",
    "date_trunc",
    "dense_rank",
    "exp",
    "first_value",
    "floor",
    "generate_series",
    "greatest",
    "initcap",
    "isempty",
    "json_agg",
    "json_array_length",
    "json_build_array",
    "json_build_object",
    "json_extract_path_text",
    "jsonb_agg",
    "jsonb_array_elements",
    "jsonb_array_length",
    "jsonb_build_array",
    "jsonb_build_object",
    "jsonb_extract_path_text",
    "jsonb_typeof",
    "lag",
    "last_value",
    "lead",
    "least",
    "left",
    "length",
    "ln",
    "log",
    "lower",
    "lpad",
    "ltrim",
    "make_timestamp",
    "make_timestamptz",
    "max",
    "min",
    "mod",
    "now",
    "nullif",
    "position",
    "power",
    "rank",
    "replace",
    "reverse",
    "right",
    "round",
    "row_number",
    "rpad",
    "rtrim",
    "sign",
    "split_part",
    "sqrt",
    "stair_util.fail",
    "stair_util.run_later",
    "starts_with",
    "string_agg",
    "strpos",
    "substr",
    "substring",
    "sum",
    "timezone",
    "to_char",
    "to_json",
    "to_jsonb",
    "to_timestamp",
    "trim",
    "trunc",
    "unnest",
    "upper",
];

/// Niladic keyword calls (`CURRENT_TIMESTAMP`): syntax, allowed only with no argument list.
pub const KEYWORD_CALLS: &[&str] = &[
    "current_date",
    "current_time",
    "current_timestamp",
    "localtime",
    "localtimestamp",
];

/// Names a `reg*` cast or typed string would resolve at run time (D-SF2).
pub const REG_TYPES: &[&str] = &[
    "regclass",
    "regcollation",
    "regconfig",
    "regdictionary",
    "regnamespace",
    "regoper",
    "regoperator",
    "regproc",
    "regprocedure",
    "regrole",
    "regtype",
];

/// Whether a body may call `name`: folded, a built-in without its `pg_catalog.` qualifier.
pub fn function_allowed(name: &str) -> bool {
    FUNCTION_ALLOWLIST.binary_search(&name).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn function_allow_lists_are_sorted_for_binary_search() {
        for list in [FUNCTION_ALLOWLIST, KEYWORD_CALLS, REG_TYPES] {
            assert!(list.windows(2).all(|pair| pair[0] < pair[1]));
        }
    }

    /// One refused member of each excluded family (D-SF2).
    #[test]
    fn function_allow_no_dangerous_function_is_allowed() {
        for name in [
            "query_to_xml",
            "query_to_xml_and_xmlschema",
            "cursor_to_xml",
            "table_to_xml",
            "schema_to_xml",
            "database_to_xml",
            "ts_stat",
            "nextval",
            "setval",
            "currval",
            "lastval",
            "set_config",
            "current_setting",
            "pg_sleep",
            "pg_advisory_lock",
            "pg_advisory_xact_lock",
            "lo_import",
            "pg_read_file",
            "pg_terminate_backend",
            "dblink",
            "to_regclass",
        ] {
            assert!(!function_allowed(name), "{name} must not be allowed");
        }
    }

    #[test]
    fn function_allow_holds_stair_util_only_by_its_qualified_names() {
        assert!(function_allowed("stair_util.fail"));
        assert!(function_allowed("stair_util.run_later"));
        assert!(!function_allowed("fail"));
        assert!(!function_allowed("run_later"));
        assert!(!function_allowed("stair_util.other"));
    }

    #[test]
    fn function_allow_lower_is_allowed_and_pg_sleep_is_not() {
        assert!(function_allowed("lower"));
        assert!(!function_allowed("pg_sleep"));
        assert!(!function_allowed("pg_catalog.lower"));
    }
}
