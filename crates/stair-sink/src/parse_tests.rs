// SPDX-License-Identifier: Apache-2.0
use serde_json::json;
use stair_bridge::{
    ApplyMode, ColumnName, LogicalType, ObjectName, Op, Reason, Secret, SecretKey, SecretSource,
    StoredPayload, StoredPosition, Value,
};
use stair_codec::{FieldType, ProjectedField, Projection};
use stair_stream::{FieldCipher, FieldReader};

use super::*;

const KEY_B64: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";
const KEY_NAME: &str = "acme.field-key-1";
const PLAINTEXT_NOTE: &str = "hunter2-plaintext";

#[derive(Clone, Default)]
struct BudgetWarnings {
    events: std::sync::Arc<std::sync::Mutex<Vec<BTreeMap<String, String>>>>,
}

impl tracing::Subscriber for BudgetWarnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        assert_eq!(*event.metadata().level(), tracing::Level::WARN);
        let mut fields = BTreeMap::new();
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                fields.insert(field.name().to_owned(), format!("{value:?}"));
            },
        );
        self.events.lock().expect("warnings").push(fields);
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

fn field(column: &str, ty: FieldType, required: bool, encrypted: bool) -> ProjectedField {
    ProjectedField {
        column: column.into(),
        path: column.into(),
        ty,
        required,
        encrypted,
    }
}

fn projection(fields: Vec<ProjectedField>, key_column: Option<&str>, label: &str) -> Projection {
    Projection {
        label: label.into(),
        key_column: key_column.map(str::to_owned),
        fields,
    }
}

fn binding(fields: Vec<ProjectedField>, key: Key, budget: Option<u64>) -> ParseBinding {
    let cipher = budget.map(|budget| {
        let key = SecretKey::from_secret(Secret::new(KEY_B64.to_owned())).expect("key");
        FieldCipher::new(key, KEY_NAME.to_owned(), budget)
    });
    ParseBinding {
        projection: projection(fields, Some("k"), "plant_line"),
        relation: ObjectName::new("readings"),
        key,
        cipher,
        org: "acme".into(),
    }
}

fn plain_fields() -> Vec<ProjectedField> {
    vec![
        field("temp", FieldType::Float, true, false),
        field("at", FieldType::TimestampTz, false, false),
        field("extra", FieldType::Json, false, false),
    ]
}

fn secret_fields() -> Vec<ProjectedField> {
    vec![
        field("temp", FieldType::Float, true, false),
        field("note", FieldType::Str, false, true),
    ]
}

fn at(offset: u8) -> Position {
    Position {
        partition: 0,
        at: StoredPosition {
            frame: vec![offset],
            instance: vec![1],
            ordinal: vec![offset],
        },
    }
}

fn record(offset: u8, key: Option<&str>, value: Option<&str>) -> SourceRecord {
    SourceRecord {
        at: at(offset),
        key: key.map(|key| key.as_bytes().to_vec()),
        value: value.map(|value| value.as_bytes().to_vec()),
    }
}

fn rows(work: &Work) -> Vec<&Vec<Value>> {
    work.tables[0]
        .ops
        .iter()
        .map(|op| match &op.op {
            Op::Upsert(row) => row,
            Op::Delete(_) => panic!("parse never deletes"),
        })
        .collect()
}

#[test]
fn plain_rows_take_declared_order_key_column_then_record_id() {
    let mut binding = binding(plain_fields(), Key::RecordId, None);
    let work = plan(
        vec![record(
            1,
            Some("m1"),
            Some(r#"{"temp":21.5,"at":"2026-11-22T10:00:00+01:00","extra":{"b":1,"a":[2]}}"#),
        )],
        &mut binding,
    )
    .expect("plan");

    let table = &work.tables[0];
    let columns: Vec<_> = table
        .columns
        .iter()
        .map(|column| (column.name.as_str(), column.ty))
        .collect();
    assert_eq!(
        columns,
        [
            ("temp", LogicalType::DoublePrecision),
            ("at", LogicalType::Timestamptz),
            ("extra", LogicalType::Jsonb),
            ("k", LogicalType::Varchar),
            ("_record_id", LogicalType::Varchar),
        ]
    );
    assert_eq!(table.mode, ApplyMode::DoNothing);
    assert_eq!(table.key, vec![ColumnName::new("_record_id")]);
    let row = rows(&work)[0];
    assert_eq!(row[0], Value::Float(21.5));
    assert_eq!(row[1], Value::TimestampMicros(1_795_338_000_000_000));
    assert_eq!(row[2], Value::Json(r#"{"a":[2],"b":1}"#.into()));
    assert_eq!(row[3], Value::Text("m1".into()));
    assert!(matches!(&row[4], Value::Text(id) if id.len() == 32));
    assert!(work.parked.is_empty());
}

#[test]
fn upsert_key_binds_declared_columns() {
    let mut binding = binding(
        plain_fields(),
        Key::Columns(vec![ColumnName::new("k")]),
        None,
    );
    let work = plan(
        vec![record(1, Some("m1"), Some(r#"{"temp":1}"#))],
        &mut binding,
    )
    .expect("plan");
    assert_eq!(work.tables[0].mode, ApplyMode::Upsert);
    assert_eq!(work.tables[0].key, vec![ColumnName::new("k")]);
}

#[test]
fn an_empty_batch_plans_nothing_and_an_all_bad_batch_still_names_the_table() {
    let mut binding = binding(plain_fields(), Key::RecordId, None);
    let empty = plan(Vec::new(), &mut binding).expect("empty");
    assert!(empty.tables.is_empty() && empty.parked.is_empty());

    let bad = plan(vec![record(1, None, Some("not json"))], &mut binding).expect("bad");
    assert_eq!(bad.tables.len(), 1);
    assert!(bad.tables[0].ops.is_empty());
    assert_eq!(bad.parked.len(), 1);
}

#[test]
fn a_refusal_parks_with_reason_and_field_and_keeps_payloads_when_nothing_is_encrypted() {
    let mut binding = binding(plain_fields(), Key::RecordId, None);
    let work = plan(
        vec![record(1, Some("m1"), Some(r#"{"temp":"21.5"}"#))],
        &mut binding,
    )
    .expect("plan");
    let letter = &work.parked[0];
    assert_eq!(letter.reason, Reason::WrongType);
    assert_eq!(letter.field.as_deref(), Some("temp"));
    assert_eq!(letter.table, Some(ObjectName::new("readings")));
    assert_eq!(letter.key, Some(StoredPayload::Bytes(b"m1".to_vec())));
    assert_eq!(
        letter.value,
        Some(StoredPayload::Bytes(br#"{"temp":"21.5"}"#.to_vec()))
    );
}

#[test]
fn a_tombstone_parks_and_keeps_the_stream_going() {
    let mut binding = binding(plain_fields(), Key::RecordId, None);
    let work = plan(
        vec![
            record(1, Some("m1"), None),
            record(2, Some("m1"), Some(r#"{"temp":1}"#)),
        ],
        &mut binding,
    )
    .expect("plan");
    assert_eq!(work.parked.len(), 1);
    assert_eq!(work.parked[0].reason, Reason::TombstoneNotDelete);
    assert_eq!(work.tables[0].ops.len(), 1);
}

fn mounted_reader() -> (FieldReader, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "stair-parse-tests-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("secrets dir");
    std::fs::write(dir.join(KEY_NAME), KEY_B64).expect("mount key");
    (FieldReader::new(SecretSource::with_root(&dir)), dir)
}

#[test]
fn an_encrypted_cell_is_an_envelope_that_opens_to_the_source_value() {
    let mut binding = binding(secret_fields(), Key::RecordId, Some(10));
    let work = plan(
        vec![record(
            1,
            None,
            Some(&format!(r#"{{"temp":2,"note":"{PLAINTEXT_NOTE}"}}"#)),
        )],
        &mut binding,
    )
    .expect("plan");
    let row = rows(&work)[0];
    let Value::Text(envelope) = &row[1] else {
        panic!("encrypted cell is text");
    };
    assert!(envelope.starts_with("cosmos-enc:1:"));
    assert!(!envelope.contains(PLAINTEXT_NOTE));
    assert_eq!(work.tables[0].columns[1].ty, LogicalType::Varchar);

    let (mut reader, dir) = mounted_reader();
    let opened = reader
        .open_field(envelope, "acme", "plant_line")
        .expect("open");
    std::fs::remove_dir_all(dir).expect("cleanup");
    assert_eq!(opened, json!(PLAINTEXT_NOTE));
}

#[test]
fn the_aad_is_the_lowercased_org_and_label_and_never_panics_on_mixed_case() {
    let mut binding = binding(
        vec![
            field("temp", FieldType::Float, true, false),
            field("when", FieldType::TimestampTz, false, true),
        ],
        Key::RecordId,
        Some(10),
    );
    binding.org = "AcMe".into();
    binding.projection.label = "Plant_Line".into();
    let work = plan(
        vec![record(
            1,
            None,
            Some(r#"{"temp":2,"when":"2026-11-22T10:00:00+01:00"}"#),
        )],
        &mut binding,
    )
    .expect("plan");
    let Value::Text(envelope) = &rows(&work)[0][1] else {
        panic!("encrypted cell is text");
    };
    let (mut reader, dir) = mounted_reader();
    let opened = reader
        .open_field(envelope, "AcMe", "Plant_Line")
        .expect("open");
    let lowered = reader
        .open_field(envelope, "acme", "plant_line")
        .expect("open");
    std::fs::remove_dir_all(dir).expect("cleanup");
    assert_eq!(opened, json!("2026-11-22T10:00:00+01:00"));
    assert_eq!(lowered, opened);
}

#[test]
fn a_refusal_from_an_encrypting_table_holds_no_key_and_no_value() {
    let mut binding = binding(secret_fields(), Key::RecordId, Some(10));
    let work = plan(
        vec![
            record(
                1,
                Some("secret-key"),
                Some(&format!(r#"{{"temp":"bad","note":"{PLAINTEXT_NOTE}"}}"#)),
            ),
            record(2, Some("secret-key"), None),
        ],
        &mut binding,
    )
    .expect("plan");
    assert_eq!(work.parked.len(), 2);
    for letter in &work.parked {
        assert_eq!((&letter.key, &letter.value), (&None, &None));
    }
    assert_eq!(work.parked[0].field.as_deref(), Some("temp"));
    assert!(!format!("{:?}", work.parked).contains(PLAINTEXT_NOTE));
}

#[test]
fn a_table_with_encrypted_fields_and_no_cipher_stops_and_still_redacts_letters() {
    let mut binding = binding(secret_fields(), Key::RecordId, None);
    let stop = plan(
        vec![record(
            1,
            None,
            Some(&format!(r#"{{"temp":2,"note":"{PLAINTEXT_NOTE}"}}"#)),
        )],
        &mut binding,
    )
    .err()
    .expect("no cipher stops");
    assert_eq!(stop.column, "note");

    let work = plan(vec![record(1, Some("k"), Some("not json"))], &mut binding).expect("letter");
    assert_eq!((&work.parked[0].key, &work.parked[0].value), (&None, &None));
}

#[test]
fn budget_warns_once_at_threshold() {
    for budget in [10_u64, 3, 1, 0] {
        let warnings = BudgetWarnings::default();
        tracing::subscriber::with_default(warnings.clone(), || {
            let mut binding = binding(secret_fields(), Key::RecordId, Some(budget));
            let payload = format!(r#"{{"temp":2,"note":"{PLAINTEXT_NOTE}"}}"#);
            let threshold = (budget * 4).div_ceil(5);

            plan(vec![record(0, None, Some(r#"{"temp":2}"#))], &mut binding)
                .expect("absent optional does not encrypt");
            assert!(warnings.events.lock().expect("warnings").is_empty());

            for used in 1..=budget {
                plan(vec![record(1, None, Some(&payload))], &mut binding).expect("plan");
                let events = warnings.events.lock().expect("warnings");
                assert_eq!(events.len(), usize::from(used >= threshold));
                if let Some(fields) = events.first() {
                    assert_eq!(
                        fields,
                        &BTreeMap::from([
                            ("key_name".into(), format!("{KEY_NAME:?}")),
                            ("used".into(), threshold.to_string()),
                            (
                                "message".into(),
                                "encryption reached 80% of per-key budget".into(),
                            ),
                        ]),
                        "only the key name and counter may accompany the warning"
                    );
                }
            }

            assert!(plan(vec![record(2, None, Some(&payload))], &mut binding).is_err());
            assert_eq!(binding.cipher.as_ref().expect("cipher").used(), budget);
            assert_eq!(
                warnings.events.lock().expect("warnings").len(),
                usize::from(budget > 0),
                "exhaustion must not emit another warning"
            );
        });
    }
}

#[test]
fn an_exhausted_budget_stops_the_batch_with_no_work_and_no_plaintext() {
    let mut binding = binding(secret_fields(), Key::RecordId, Some(1));
    let stop = plan(
        vec![
            record(
                1,
                None,
                Some(&format!(r#"{{"temp":1,"note":"{PLAINTEXT_NOTE}"}}"#)),
            ),
            record(
                2,
                None,
                Some(&format!(r#"{{"temp":2,"note":"{PLAINTEXT_NOTE}"}}"#)),
            ),
        ],
        &mut binding,
    )
    .err()
    .expect("second encrypt exhausts the budget");
    assert_eq!(
        stop,
        ParseStop {
            column: "note".into()
        }
    );
    assert!(!format!("{stop:?}").contains(PLAINTEXT_NOTE));
    assert!(!format!("{binding_debug:?}", binding_debug = binding.cipher).contains(PLAINTEXT_NOTE));
}

#[test]
fn an_absent_encrypted_optional_is_null_and_spends_no_budget() {
    let mut binding = binding(secret_fields(), Key::RecordId, Some(1));
    let work = plan(vec![record(1, None, Some(r#"{"temp":2}"#))], &mut binding).expect("plan");
    assert_eq!(rows(&work)[0][1], Value::Null);
    assert_eq!(binding.cipher.as_ref().expect("cipher").used(), 0);
}

#[test]
fn republish_rows_carry_org_event_record_id_and_the_pd11_spelling() {
    let mut binding = binding(plain_fields(), Key::RecordId, None);
    let work = plan(
        vec![
            record(
                1,
                Some("m1"),
                Some(r#"{"temp":21.5,"at":"2026-11-22T10:00:00+01:00","extra":{"a":[2]}}"#),
            ),
            record(2, Some("m1"), Some(r#"{"temp":"bad"}"#)),
            record(3, Some("m1"), None),
        ],
        &mut binding,
    )
    .expect("plan");
    let republished = republish_rows(&work, "acme", "readings");
    assert_eq!(republished.len(), 1, "dead letters are not republished");
    let value: serde_json::Value = serde_json::from_slice(&republished[0].value).expect("json");
    let Value::Text(id) = &rows(&work)[0][4] else {
        panic!("record id is text");
    };
    assert_eq!(
        value,
        json!({
            "temp": 21.5,
            "at": "2026-11-22T09:00:00.000000Z",
            "extra": {"a": [2]},
            "k": "m1",
            "_record_id": id,
            "organization_id": "acme",
            "event_id": "readings",
        })
    );
    assert_eq!(republished[0].key.as_deref(), Some(id.as_bytes()));
}

#[test]
fn republish_key_is_the_canonical_json_of_the_upsert_key_values() {
    let mut binding = binding(
        plain_fields(),
        Key::Columns(vec![ColumnName::new("k"), ColumnName::new("temp")]),
        None,
    );
    let work = plan(
        vec![record(1, Some("m1"), Some(r#"{"temp":1}"#))],
        &mut binding,
    )
    .expect("plan");
    let republished = republish_rows(&work, "acme", "readings");
    assert_eq!(
        republished[0].key.as_deref(),
        Some(br#"{"k":"m1","temp":1.0}"#.as_slice())
    );
}

#[test]
fn republished_encrypted_cells_are_envelopes_never_plaintext() {
    let mut binding = binding(secret_fields(), Key::RecordId, Some(10));
    let work = plan(
        vec![record(
            1,
            None,
            Some(&format!(r#"{{"temp":2,"note":"{PLAINTEXT_NOTE}"}}"#)),
        )],
        &mut binding,
    )
    .expect("plan");
    let republished = republish_rows(&work, "acme", "readings");
    let text = String::from_utf8(republished[0].value.clone()).expect("utf8");
    assert!(text.contains("cosmos-enc:1:"));
    assert!(!text.contains(PLAINTEXT_NOTE));
}

#[test]
fn the_policy_creates_adds_and_refuses_the_rest() {
    let policy = parse_policy();
    assert!(!policy.provisioned && policy.auto_add_columns);
    assert!(!policy.hold_on_breaking);
}
