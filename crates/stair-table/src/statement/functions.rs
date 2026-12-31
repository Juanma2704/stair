// SPDX-License-Identifier: Apache-2.0
//! The function allowlist (P12.43 D-ST4). A name outside it is refused, so `pg_read_file`,
//! `pg_sleep`, `set_config`, `nextval`, `dblink`, `lo_*` and `pg_terminate_backend` never
//! reach an engine. Each later addition needs a conformance row on both engines.

const ALLOWED: &[&str] = &[
    "count", "sum", "min", "max", "avg", "lower", "upper", "coalesce", "abs", "length", "nullif",
];

pub(super) fn allowed(name: &str) -> bool {
    ALLOWED.iter().any(|known| known.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listed_names_pass_in_any_case_and_others_do_not() {
        assert!(allowed("COUNT") && allowed("nullif"));
        for name in [
            "pg_sleep",
            "pg_read_file",
            "set_config",
            "nextval",
            "lo_import",
            "now",
        ] {
            assert!(!allowed(name), "{name}");
        }
    }
}
