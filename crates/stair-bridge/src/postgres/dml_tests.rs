// SPDX-License-Identifier: Apache-2.0
//! # DEPRECATED / STOPPED (2026-09-08)
//!
//! Failed Phase-8 ontology-action attempt. Not production. Do not extend,
//! cite as law, or ship. Redesign from scratch in a later session.
//! Historical reference only of a rejected approach.

use super::*;
use crate::probe::CastToken;
use crate::{ColumnName, LogicalType, ObjectName, PgSchema, Value};

fn schema() -> PgSchema {
    PgSchema::public()
}

fn table(name: &str) -> ObjectName {
    ObjectName::new(name)
}

fn col(name: &str) -> ColumnName {
    ColumnName::new(name)
}

fn typed<'a>(column: &'a ColumnName, ty: LogicalType, value: &'a Value) -> TypedAssign<'a> {
    TypedAssign {
        column,
        cast: CastToken::from(ty),
        value,
    }
}

fn fields<'a>(assigns: &'a [Assign<'a>]) -> Fields<'a> {
    Fields::new(assigns).expect("non-empty")
}

fn placeholders(sql: &str) -> Vec<usize> {
    let mut out = Vec::new();
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() {
            i += 1;
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            out.push(sql[start..i].parse().expect("$n"));
        } else {
            i += 1;
        }
    }
    out
}

fn assert_placeholder_law(prepared: &Prepared) {
    let nums = placeholders(prepared.sql());
    assert_eq!(nums.len(), prepared.params().len());
    let n = nums.len();
    assert_eq!(nums, (1..=n).collect::<Vec<_>>());
}

#[test]
fn fields_new_rejects_empty() {
    assert!(Fields::new(&[]).is_none());
}

#[test]
fn plain_insert() {
    let schema = schema();
    let table = table("machine");
    let machine_id = col("machine_id");
    let zone = col("zone");
    let k = Value::BigInt(3);
    let z = Value::Text("north".into());
    let assigns = [
        Assign {
            column: &machine_id,
            value: &k,
        },
        Assign {
            column: &zone,
            value: &z,
        },
    ];
    let prepared = render_insert(&Insert {
        schema: &schema,
        table: &table,
        fields: fields(&assigns),
    });
    assert_eq!(
        prepared.sql(),
        r#"INSERT INTO "public"."machine" ("machine_id", "zone") VALUES ($1, $2)"#
    );
    assert_eq!(prepared.params(), &[k, z]);
    assert_placeholder_law(&prepared);
}

#[test]
fn update_by_pk() {
    let schema = schema();
    let table = table("machine");
    let zone = col("zone");
    let z = Value::Text("north".into());
    let assigns = [Assign {
        column: &zone,
        value: &z,
    }];
    let filter = Pred::Eq {
        column: col("machine_id"),
        value: Value::BigInt(3),
    };
    let prepared = render_update(&Update {
        schema: &schema,
        table: &table,
        set: fields(&assigns),
        filter: &filter,
    });
    assert_eq!(
        prepared.sql(),
        r#"UPDATE "public"."machine" SET "zone" = $1 WHERE "machine_id" = $2"#
    );
    assert_eq!(
        prepared.params(),
        &[Value::Text("north".into()), Value::BigInt(3)]
    );
    assert_placeholder_law(&prepared);
}

#[test]
fn conditional_update_with_is_null() {
    let schema = schema();
    let table = table("machine");
    let zone = col("zone");
    let z = Value::Text("north".into());
    let assigns = [Assign {
        column: &zone,
        value: &z,
    }];
    let filter = Pred::All(vec![
        Pred::Eq {
            column: col("status"),
            value: Value::Text("active".into()),
        },
        Pred::IsNull {
            column: col("retired_at"),
        },
    ]);
    let prepared = render_update(&Update {
        schema: &schema,
        table: &table,
        set: fields(&assigns),
        filter: &filter,
    });
    assert_eq!(
        prepared.sql(),
        r#"UPDATE "public"."machine" SET "zone" = $1 WHERE ("status" = $2 AND "retired_at" IS NULL)"#
    );
    assert_eq!(
        prepared.params(),
        &[Value::Text("north".into()), Value::Text("active".into())]
    );
    assert_placeholder_law(&prepared);
}

#[test]
fn delete_by_pk() {
    let schema = schema();
    let table = table("machine");
    let filter = Pred::Eq {
        column: col("machine_id"),
        value: Value::BigInt(3),
    };
    let prepared = render_delete(&Delete {
        schema: &schema,
        table: &table,
        filter: &filter,
    });
    assert_eq!(
        prepared.sql(),
        r#"DELETE FROM "public"."machine" WHERE "machine_id" = $1"#
    );
    assert_eq!(prepared.params(), &[Value::BigInt(3)]);
    assert_placeholder_law(&prepared);
}

#[test]
fn add_link_is_update_setting_fk() {
    let schema = schema();
    let table = table("machine");
    let fk = col("site_id");
    let v = Value::Text("M-1".into());
    let assigns = [Assign {
        column: &fk,
        value: &v,
    }];
    let filter = Pred::Eq {
        column: col("machine_id"),
        value: Value::BigInt(3),
    };
    let prepared = render_update(&Update {
        schema: &schema,
        table: &table,
        set: fields(&assigns),
        filter: &filter,
    });
    assert_eq!(
        prepared.sql(),
        r#"UPDATE "public"."machine" SET "site_id" = $1 WHERE "machine_id" = $2"#
    );
    assert_eq!(
        prepared.params(),
        &[Value::Text("M-1".into()), Value::BigInt(3)]
    );
    assert_placeholder_law(&prepared);
}

#[test]
fn empty_all_renders_false_fail_closed() {
    let schema = schema();
    let table = table("machine");
    let filter = Pred::All(vec![]);
    let prepared = render_delete(&Delete {
        schema: &schema,
        table: &table,
        filter: &filter,
    });
    assert_eq!(
        prepared.sql(),
        r#"DELETE FROM "public"."machine" WHERE FALSE"#
    );
    assert!(prepared.params().is_empty());
    assert_placeholder_law(&prepared);
}

#[test]
fn nested_all_is_parenthesised() {
    let schema = schema();
    let table = table("machine");
    let filter = Pred::All(vec![Pred::All(vec![Pred::Eq {
        column: col("a"),
        value: Value::Int(1),
    }])]);
    let prepared = render_delete(&Delete {
        schema: &schema,
        table: &table,
        filter: &filter,
    });
    assert_eq!(
        prepared.sql(),
        r#"DELETE FROM "public"."machine" WHERE (("a" = $1))"#
    );
    assert_eq!(prepared.params(), &[Value::Int(1)]);
}

#[test]
fn equal_values_are_not_interned() {
    let schema = schema();
    let table = table("machine");
    let filter = Pred::All(vec![
        Pred::Eq {
            column: col("a"),
            value: Value::Text("x".into()),
        },
        Pred::Eq {
            column: col("b"),
            value: Value::Text("x".into()),
        },
    ]);
    let prepared = render_delete(&Delete {
        schema: &schema,
        table: &table,
        filter: &filter,
    });
    assert_eq!(
        prepared.sql(),
        r#"DELETE FROM "public"."machine" WHERE ("a" = $1 AND "b" = $2)"#
    );
    assert_eq!(
        prepared.params(),
        &[Value::Text("x".into()), Value::Text("x".into())]
    );
    assert_placeholder_law(&prepared);
}

#[test]
fn is_null_consumes_no_placeholder_eq_null_binds() {
    let schema = schema();
    let table = table("machine");
    let filter = Pred::All(vec![
        Pred::IsNull {
            column: col("retired_at"),
        },
        Pred::Eq {
            column: col("note"),
            value: Value::Null,
        },
    ]);
    let prepared = render_delete(&Delete {
        schema: &schema,
        table: &table,
        filter: &filter,
    });
    assert_eq!(
        prepared.sql(),
        r#"DELETE FROM "public"."machine" WHERE ("retired_at" IS NULL AND "note" = $1)"#
    );
    assert!(!prepared.sql().contains(r#""note" IS NULL"#));
    assert_eq!(prepared.params(), &[Value::Null]);
    assert_placeholder_law(&prepared);
}

#[test]
fn dotted_table_is_quoted_whole() {
    let schema = schema();
    let table = table("staging.cycle");
    let id = col("id");
    let v = Value::BigInt(1);
    let assigns = [Assign {
        column: &id,
        value: &v,
    }];
    let prepared = render_insert(&Insert {
        schema: &schema,
        table: &table,
        fields: fields(&assigns),
    });
    assert_eq!(
        prepared.sql(),
        r#"INSERT INTO "public"."staging.cycle" ("id") VALUES ($1)"#
    );
    assert!(!prepared.sql().contains(r#""staging"."cycle""#));
}

#[test]
fn embedded_quote_in_ident_doubles() {
    let schema = schema();
    let table = table(r#"a"b"#);
    let id = col(r#"c"d"#);
    let v = Value::Int(1);
    let assigns = [Assign {
        column: &id,
        value: &v,
    }];
    let prepared = render_insert(&Insert {
        schema: &schema,
        table: &table,
        fields: fields(&assigns),
    });
    assert_eq!(
        prepared.sql(),
        r#"INSERT INTO "public"."a""b" ("c""d") VALUES ($1)"#
    );
}

#[test]
fn prepared_debug_prints_sql_and_count_never_values() {
    let schema = schema();
    let table = table("machine");
    let zone = col("zone");
    let z = Value::Text("north".into());
    let assigns = [Assign {
        column: &zone,
        value: &z,
    }];
    let prepared = render_insert(&Insert {
        schema: &schema,
        table: &table,
        fields: fields(&assigns),
    });
    let debug = format!("{prepared:?}");
    assert!(debug.contains("INSERT INTO"));
    assert!(debug.contains("params: 1"));
    assert!(!debug.contains("north"));
    assert!(!debug.contains("Text("));
}

fn machine_id() -> ColumnName {
    col("machine_id")
}

fn zone_col() -> ColumnName {
    col("zone")
}

#[test]
fn upsert_cte() {
    let schema = schema();
    let table = table("machine");
    let key_col = machine_id();
    let zone = zone_col();
    let k = Value::BigInt(3);
    let z = Value::Text("north".into());
    let fields = [typed(&zone, LogicalType::Varchar, &z)];
    let prepared = render_upsert(&Upsert {
        schema: &schema,
        table: &table,
        key: typed(&key_col, LogicalType::BigInt, &k),
        fields: &fields,
    });
    assert_eq!(
        prepared.sql(),
        concat!(
            r#"WITH upsert AS (UPDATE "public"."machine" SET "zone" = $1 WHERE "machine_id" = $2 RETURNING "machine_id")"#,
            "\n",
            r#"INSERT INTO "public"."machine" ("machine_id", "zone") SELECT $2::BIGINT, $1::VARCHAR WHERE NOT EXISTS (SELECT 1 FROM upsert)"#,
        )
    );
    assert_eq!(
        prepared.params(),
        &[Value::Text("north".into()), Value::BigInt(3)]
    );
    let nums = placeholders(prepared.sql());
    assert_eq!(nums, vec![1, 2, 2, 1]);
    assert_eq!(prepared.params().len(), 2);
}

#[test]
fn upsert_no_fields_is_key_only_insert() {
    let schema = schema();
    let table = table("machine");
    let key_col = machine_id();
    let k = Value::BigInt(3);
    let prepared = render_upsert(&Upsert {
        schema: &schema,
        table: &table,
        key: typed(&key_col, LogicalType::BigInt, &k),
        fields: &[],
    });
    assert_eq!(
        prepared.sql(),
        r#"INSERT INTO "public"."machine" ("machine_id") VALUES ($1)"#
    );
    assert_eq!(prepared.params(), &[Value::BigInt(3)]);
    assert!(!prepared.sql().contains("::"));
    assert_placeholder_law(&prepared);
}

#[test]
fn point_read() {
    let schema = schema();
    let table = table("machine");
    let zone = col("zone");
    let pk = col("machine_id");
    let k = Value::BigInt(3);
    let prepared = render_point_read(&PointRead {
        schema: &schema,
        table: &table,
        column: &zone,
        key: Assign {
            column: &pk,
            value: &k,
        },
    });
    assert_eq!(
        prepared.sql(),
        // P8.6 amends P8.4 D9: projection is `::text` so the read is total.
        r#"SELECT "zone"::text FROM "public"."machine" WHERE "machine_id" = $1 LIMIT 1"#
    );
    assert_eq!(prepared.params(), &[Value::BigInt(3)]);
    assert_placeholder_law(&prepared);
}

#[test]
fn casts_only_on_cte_select_list() {
    let schema = schema();
    let table = table("machine");
    let key_col = machine_id();
    let zone = zone_col();
    let k = Value::BigInt(3);
    let z = Value::Text("north".into());
    let fields = [typed(&zone, LogicalType::Varchar, &z)];
    let cte = render_upsert(&Upsert {
        schema: &schema,
        table: &table,
        key: typed(&key_col, LogicalType::BigInt, &k),
        fields: &fields,
    });
    let select = cte.sql().split(" SELECT ").nth(1).expect("SELECT");
    assert!(select.starts_with("$2::BIGINT, $1::VARCHAR "));
    let update_half = cte.sql().split(")\nINSERT").next().expect("UPDATE half");
    assert!(!update_half.contains("::"));
}
