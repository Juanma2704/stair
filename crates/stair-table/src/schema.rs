// SPDX-License-Identifier: Apache-2.0
//! Body rows against the declared columns.

use stair_bridge::LogicalType;

use crate::error::{RecordFault, TableError, invalid_record};
use crate::model::{ResolvedTable, Row, Scalar};
use crate::query::logical_of;

const MAX_BIND_PARAMS: usize = 65_535;

pub fn check_rows(rows: &[Row], table: &ResolvedTable, upsert: bool) -> Result<(), TableError> {
    let width = rows.first().map(|row| row.cells().len()).unwrap_or(0);
    if rows.len().saturating_mul(width) > MAX_BIND_PARAMS {
        return Err(invalid_record(None, RecordFault::BodyShape));
    }
    for (index, row) in rows.iter().enumerate() {
        check_row(row, table, upsert, index)?;
    }
    Ok(())
}

fn check_row(
    row: &Row,
    table: &ResolvedTable,
    upsert: bool,
    index: usize,
) -> Result<(), TableError> {
    for (name, value) in row.cells() {
        let Some(decl) = table.columns.iter().find(|decl| decl.name.as_str() == name) else {
            return Err(invalid_record(
                Some(index),
                RecordFault::UnknownColumn {
                    declared: table.declared_hint(),
                },
            ));
        };
        if !value_fits(value, &decl.data_type) {
            let reason = match logical_of(&decl.data_type) {
                Some(LogicalType::Timestamp | LogicalType::Timestamptz) => {
                    RecordFault::BadTimestamp {
                        column: name.clone(),
                    }
                }
                _ => RecordFault::BadType,
            };
            return Err(invalid_record(Some(index), reason));
        }
    }
    if upsert {
        for key in &table.key {
            let present = row.cells().iter().any(|(name, _)| name == key.as_str());
            if !present {
                return Err(invalid_record(Some(index), RecordFault::BodyShape));
            }
        }
    }
    Ok(())
}

fn value_fits(value: &Scalar, data_type: &str) -> bool {
    if matches!(value, Scalar::Null) {
        return true;
    }
    match logical_of(data_type) {
        Some(LogicalType::Integer | LogicalType::BigInt | LogicalType::DoublePrecision) => {
            matches!(value, Scalar::Number(_) | Scalar::Text(_))
        }
        Some(LogicalType::Boolean) => matches!(value, Scalar::Bool(_) | Scalar::Text(_)),
        // Integer microseconds arrive as a JSON number (timestamp input D-TS2).
        Some(LogicalType::Timestamp | LogicalType::Timestamptz) => {
            matches!(value, Scalar::Number(_) | Scalar::Text(_))
        }
        Some(LogicalType::Varchar | LogicalType::Text) => true,
        Some(LogicalType::Bytea | LogicalType::Jsonb) | None => false,
    }
}

#[cfg(test)]
mod tests {
    use stair_codec::WriteMode;

    use super::*;
    use crate::model::{
        ColumnDecl, ColumnName, OrgId, PgRelation, PhysicalTableId, SecretRef, TableName,
        TableShape,
    };

    fn table(columns: &[(&str, &str)], key: &[&str]) -> ResolvedTable {
        ResolvedTable {
            engine_owned: false,
            org: OrgId::new("acme"),
            name: TableName::new("items"),
            physical: PhysicalTableId::new("phys"),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: 1,
            columns: columns
                .iter()
                .map(|(name, ty)| ColumnDecl {
                    name: ColumnName::new(*name),
                    data_type: (*ty).into(),
                    nullable: true,
                    column_id: 0,
                })
                .collect(),
            key: key.iter().copied().map(ColumnName::new).collect(),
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

    fn row(cells: &[(&str, Scalar)]) -> Row {
        Row::new(
            cells
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect(),
        )
    }

    #[test]
    fn ct_table_integer_text_addressable() {
        use crate::query::logical_of;
        assert_eq!(logical_of("integer"), Some(LogicalType::Integer));
        assert_eq!(logical_of("text"), Some(LogicalType::Text));
        // describe lists only columns `logical_of` answers for.
        assert_eq!(logical_of("bytea"), None);
        assert!(value_fits(&Scalar::Number("7".into()), "integer"));
        assert!(value_fits(&Scalar::Text("7".into()), "integer"));
        assert!(!value_fits(&Scalar::Bool(true), "integer"));
        for scalar in [
            Scalar::Text("a".into()),
            Scalar::Number("1".into()),
            Scalar::Bool(true),
        ] {
            assert!(value_fits(&scalar, "text"));
        }
        assert!(!value_fits(&Scalar::Text("ff".into()), "bytea"));
    }

    #[test]
    fn unknown_column_lists_first_twenty_declared() {
        let cols: Vec<(String, String)> = (0..21)
            .map(|i| (format!("c{i}"), "varchar".to_owned()))
            .collect();
        let refs: Vec<(&str, &str)> = cols.iter().map(|(n, t)| (n.as_str(), t.as_str())).collect();
        let table = table(&refs, &[]);
        let got = check_rows(
            &[row(&[("missing", Scalar::Text("x".into()))])],
            &table,
            false,
        )
        .unwrap_err();
        let TableError::InvalidRecord {
            row: Some(0),
            reason: RecordFault::UnknownColumn { declared },
        } = got
        else {
            panic!("{got:?}");
        };
        assert_eq!(declared.len(), 20);
        assert_eq!(declared[0], "c0");
        assert_eq!(declared[19], "c19");
        assert!(!declared.iter().any(|name| name == "c20"));
    }

    #[test]
    fn type_and_upsert_and_bind_cap() {
        let items = table(
            &[
                ("id", "bigint"),
                ("name", "varchar"),
                ("active", "boolean"),
                ("ts", "timestamptz"),
            ],
            &["id"],
        );
        assert!(
            check_rows(
                &[row(&[
                    ("id", Scalar::Number("1".into())),
                    ("name", Scalar::Text("a".into())),
                    ("active", Scalar::Bool(true)),
                    ("ts", Scalar::Text("2020-01-01T00:00:00Z".into())),
                ])],
                &items,
                true
            )
            .is_ok()
        );
        assert!(check_rows(&[row(&[("id", Scalar::Null)])], &items, true).is_ok());
        assert!(matches!(
            check_rows(&[row(&[("id", Scalar::Bool(true))])], &items, false),
            Err(TableError::InvalidRecord {
                reason: RecordFault::BadType,
                ..
            })
        ));
        assert_eq!(
            check_rows(&[row(&[("ts", Scalar::Bool(true))])], &items, false),
            Err(invalid_record(
                Some(0),
                RecordFault::BadTimestamp {
                    column: "ts".into()
                }
            ))
        );
        assert!(
            check_rows(
                &[row(&[("ts", Scalar::Number("1797888590123000".into()))])],
                &items,
                false
            )
            .is_ok()
        );
        assert!(matches!(
            check_rows(&[row(&[("name", Scalar::Text("a".into()))])], &items, true),
            Err(TableError::InvalidRecord {
                reason: RecordFault::BodyShape,
                ..
            })
        ));
        assert!(!too_many_binds(1, MAX_BIND_PARAMS));
        assert!(too_many_binds(1, MAX_BIND_PARAMS + 1));
        assert!(too_many_binds(2, 32_768));
    }

    fn too_many_binds(rows: usize, width: usize) -> bool {
        rows.saturating_mul(width) > MAX_BIND_PARAMS
    }
}
