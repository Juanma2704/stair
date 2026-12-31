// SPDX-License-Identifier: Apache-2.0
//! Stage constant and the `[v1.1]` feature gate. Runs before `route::check`.

use stair_table::{
    Capabilities, Expr, Feature, Logic, Method, Op, Query, Refusal, TableError, Unsupported,
};

use super::error::plain;
use super::headers::{AcceptOutcome, ParsedHeaders, Resolution};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    V1,
    V1_1,
}

impl Stage {
    pub const CURRENT: Stage = Stage::V1;

    fn allows(self, needed: Stage) -> bool {
        match (self, needed) {
            (Stage::V1_1, _) | (Stage::V1, Stage::V1) => true,
            (Stage::V1, Stage::V1_1) => false,
        }
    }
}

pub fn stage_of(feature: Feature) -> Stage {
    match feature {
        Feature::Range
        | Feature::ContentRange
        | Feature::CountExact
        | Feature::Head
        | Feature::AndGroup
        | Feature::NestedGroup
        | Feature::Negation
        | Feature::Like
        | Feature::SingleObject
        | Feature::IgnoreDuplicates => Stage::V1_1,
    }
}

pub fn gate(
    stage: Stage,
    method: Method,
    query: &Query,
    headers: &ParsedHeaders,
) -> Result<(), Refusal> {
    gate_inner(stage, method, query, headers).map_err(plain)
}

fn gate_inner(
    stage: Stage,
    method: Method,
    query: &Query,
    headers: &ParsedHeaders,
) -> Result<(), TableError> {
    if method == Method::Head {
        return refuse(stage, Feature::Head);
    }
    if headers.range.is_some() {
        refuse(stage, Feature::Range)?;
    }
    if headers.prefs.count_exact {
        refuse(stage, Feature::CountExact)?;
    }
    if headers.accept == AcceptOutcome::SingleObject {
        refuse(stage, Feature::SingleObject)?;
    }
    if headers.prefs.resolution == Some(Resolution::Ignore) {
        refuse(stage, Feature::IgnoreDuplicates)?;
    }
    walk(stage, &query.filter)
}

fn walk(stage: Stage, exprs: &[Expr]) -> Result<(), TableError> {
    for expr in exprs {
        match expr {
            Expr::Leaf { negated, op, .. } => {
                if *negated {
                    refuse(stage, Feature::Negation)?;
                }
                if matches!(
                    op,
                    Op::Like {
                        case_insensitive: false,
                        ..
                    }
                ) {
                    refuse(stage, Feature::Like)?;
                }
            }
            Expr::Group {
                negated,
                logic,
                terms,
            } => {
                if *negated {
                    refuse(stage, Feature::Negation)?;
                }
                if *logic == Logic::And {
                    refuse(stage, Feature::AndGroup)?;
                }
                if terms.iter().any(|term| matches!(term, Expr::Group { .. })) {
                    refuse(stage, Feature::NestedGroup)?;
                }
                walk(stage, terms)?;
            }
        }
    }
    Ok(())
}

fn refuse(stage: Stage, feature: Feature) -> Result<(), TableError> {
    if stage.allows(stage_of(feature)) {
        Ok(())
    } else {
        Err(TableError::NotSupported {
            what: Unsupported::Deferred(feature),
        })
    }
}

pub fn enabled_operations(stage: Stage, caps: &Capabilities) -> Capabilities {
    let _ = stage;
    *caps
}

#[cfg(test)]
mod tests {
    use stair_table::{
        ColumnDecl, ColumnName, OrgId, PgRelation, PhysicalTableId, Query, RouteRequest, SecretRef,
        TableName, TableShape, WriteMode, check,
    };

    use super::*;
    use crate::rest::headers::{Prefs, Return, parse_headers};
    use crate::rest::query::{QueryLimits, parse_query};

    fn headers(pairs: &[(&str, &str)], method: Method) -> ParsedHeaders {
        parse_headers(pairs, method).unwrap()
    }

    fn empty_headers() -> ParsedHeaders {
        ParsedHeaders {
            prefs: Prefs {
                ret: Return::Minimal,
                ret_sent: false,
                resolution: None,
                count_exact: false,
            },
            accept: AcceptOutcome::Array,
            range: None,
            json_body: true,
            idempotency_key: None,
            token: None,
            schema_revision: None,
        }
    }

    fn query(raw: &str, method: Method) -> Query {
        parse_query(raw, method, &QueryLimits::default()).unwrap()
    }

    fn operational() -> stair_table::ResolvedTable {
        stair_table::ResolvedTable {
            engine_owned: false,
            org: OrgId::new("acme"),
            name: TableName::new("items"),
            physical: PhysicalTableId::new("phys"),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: 1,
            columns: vec![ColumnDecl {
                name: ColumnName::new("id"),
                data_type: "bigint".into(),
                nullable: false,
                column_id: 0,
            }],
            key: vec![ColumnName::new("id")],
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::Operational {
                relation: PgRelation {
                    schema: "acme".into(),
                    table: "items".into(),
                },
                mirrored: false,
                synced: false,
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new("db"),
            kafka_secret_ref: None,
        }
    }

    fn deferred(feature: Feature) -> TableError {
        TableError::NotSupported {
            what: Unsupported::Deferred(feature),
        }
    }

    #[test]
    fn every_v1_1_row_is_501_and_malformed_stays_400() {
        let q = Query::empty();
        let range = headers(&[("Range", "0-9")], Method::Get);
        assert_eq!(
            gate(Stage::V1, Method::Get, &q, &range).unwrap_err().error,
            deferred(Feature::Range)
        );
        assert!(gate(Stage::V1_1, Method::Get, &q, &range).is_ok());

        let count = headers(&[("Prefer", "count=exact")], Method::Get);
        assert_eq!(
            gate(Stage::V1, Method::Get, &q, &count).unwrap_err().error,
            deferred(Feature::CountExact)
        );
        let object = headers(
            &[("Accept", "application/vnd.pgrst.object+json")],
            Method::Get,
        );
        assert_eq!(
            gate(Stage::V1, Method::Get, &q, &object).unwrap_err().error,
            deferred(Feature::SingleObject)
        );
        let ignore = headers(&[("Prefer", "resolution=ignore-duplicates")], Method::Post);
        assert_eq!(
            gate(Stage::V1, Method::Post, &q, &ignore)
                .unwrap_err()
                .error,
            deferred(Feature::IgnoreDuplicates)
        );
        assert_eq!(
            gate(Stage::V1, Method::Head, &q, &empty_headers())
                .unwrap_err()
                .error,
            deferred(Feature::Head)
        );

        let and_q = query("and=(id.eq.1,name.eq.a)", Method::Get);
        assert_eq!(
            gate(Stage::V1, Method::Get, &and_q, &empty_headers())
                .unwrap_err()
                .error,
            deferred(Feature::AndGroup)
        );
        let nested = query("or=(id.eq.1,and(name.eq.a,qty.eq.1))", Method::Get);
        assert_eq!(
            gate(Stage::V1, Method::Get, &nested, &empty_headers())
                .unwrap_err()
                .error,
            deferred(Feature::NestedGroup)
        );
        let not_q = query("id=not.eq.1", Method::Get);
        assert_eq!(
            gate(Stage::V1, Method::Get, &not_q, &empty_headers())
                .unwrap_err()
                .error,
            deferred(Feature::Negation)
        );
        let like = query("name=like.*pp*", Method::Get);
        assert_eq!(
            gate(Stage::V1, Method::Get, &like, &empty_headers())
                .unwrap_err()
                .error,
            deferred(Feature::Like)
        );
        let ilike = query("name=ilike.a*", Method::Get);
        assert!(gate(Stage::V1, Method::Get, &ilike, &empty_headers()).is_ok());

        assert!(matches!(
            parse_headers(&[("Prefer", "return=repr")], Method::Get)
                .unwrap_err()
                .error,
            TableError::InvalidQuery { .. }
        ));
        assert!(matches!(
            parse_headers(&[("Range", "3-1")], Method::Get)
                .unwrap_err()
                .error,
            TableError::InvalidQuery { .. }
        ));
        assert!(matches!(
            parse_headers(&[("Prefer", "return=headers-only")], Method::Get)
                .unwrap_err()
                .error,
            TableError::NotSupported {
                what: Unsupported::Excluded
            }
        ));
        assert!(!matches!(
            gate(Stage::V1, Method::Get, &q, &range).unwrap_err().error,
            TableError::NotSupported {
                what: Unsupported::SchemaChange
            }
        ));
    }

    #[test]
    fn gate_runs_before_route_check() {
        let table = operational();
        let q = Query::empty();
        let range = headers(&[("Range", "0-9")], Method::Get);
        let gate_err = gate(Stage::V1, Method::Get, &q, &range).unwrap_err().error;
        assert_eq!(gate_err, deferred(Feature::Range));
        let request = RouteRequest {
            method: Method::Get,
            query: &q,
            count_exact: false,
            expect_one: false,
            merge_duplicates: false,
            representation: false,
            idempotency_key: false,
        };
        assert!(check(&table, &request).is_ok());
    }
}
