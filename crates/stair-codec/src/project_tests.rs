// SPDX-License-Identifier: Apache-2.0
use super::{
    FieldType, ParseCell, ParseValue, ProjectedField, Projection, Refusal, RefusalReason, project,
};
use crate::{TS_MAX_US, TS_MIN_US};
use serde_json::Value;

const FROM: &str = "fanuc_execution";

enum Expected {
    Row(Vec<(&'static str, Option<ParseValue>)>),
    Refused(Refusal),
}

fn row(cells: Vec<(&'static str, Option<ParseValue>)>) -> Expected {
    Expected::Row(cells)
}

fn refused(reason: RefusalReason, field: Option<&str>) -> Expected {
    Expected::Refused(Refusal {
        reason,
        field: field.map(str::to_owned),
    })
}

struct Case<'a> {
    name: &'static str,
    fields: Vec<ProjectedField>,
    key: Option<&'a [u8]>,
    payload: &'a [u8],
    expected: Expected,
}

fn case<'a>(
    name: &'static str,
    fields: Vec<ProjectedField>,
    key: Option<&'a [u8]>,
    payload: &'a [u8],
    expected: Expected,
) -> Case<'a> {
    Case {
        name,
        fields,
        key,
        payload,
        expected,
    }
}

fn f(column: &str, path: &str, ty: FieldType, required: bool) -> ProjectedField {
    ProjectedField {
        column: column.into(),
        path: path.into(),
        ty,
        required,
        encrypted: false,
    }
}

fn enc(column: &str, path: &str, ty: FieldType, required: bool) -> ProjectedField {
    ProjectedField {
        encrypted: true,
        ..f(column, path, ty, required)
    }
}

fn all_types() -> Vec<ProjectedField> {
    use FieldType::*;
    vec![
        f("s", "s", Str, true),
        f("i", "i", Int, true),
        f("f", "f", Float, true),
        f("b", "b", Bool, true),
        f("j", "j", Json, true),
        f("ms", "ms", UnixMs, true),
        f("sec", "sec", UnixS, true),
        f("tz", "tz", TimestampTz, true),
    ]
}

const VALID_ALL: &str = r#"{"s":"x","i":42,"f":1.5,"b":true,"j":{"a":[1,2]},"ms":1700000000123,"sec":1700000000,"tz":"2026-11-21T10:00:00Z"}"#;
const TS_2026_11_21_10: i64 = 1_795_255_200_000_000;

// Inputs and unchanged expectations come from the S12 harness. V64 records the overrides.
#[test]
fn projects_s12_cases() {
    use FieldType::*;
    let s = |text: &str| Some(ParseValue::Str(text.to_owned()));
    let cases = [
        case(
            "all_eight_types_valid",
            all_types(),
            None,
            VALID_ALL.as_bytes(),
            row(vec![
                ("s", s("x")),
                ("i", Some(ParseValue::Int(42))),
                ("f", Some(ParseValue::Float(1.5))),
                ("b", Some(ParseValue::Bool(true))),
                (
                    "j",
                    Some(ParseValue::Json(serde_json::json!({"a":[1,2]}).to_string())),
                ),
                ("ms", Some(ParseValue::TimestampUs(1_700_000_000_123_000))),
                ("sec", Some(ParseValue::TimestampUs(1_700_000_000_000_000))),
                ("tz", Some(ParseValue::TimestampUs(TS_2026_11_21_10))),
            ]),
        ),
        case(
            "json_null_required_is_jsonb_null",
            vec![f("j", "j", Json, true)],
            None,
            br#"{"j":null}"#,
            refused(RefusalReason::MissingRequired, Some("j")),
        ),
        case(
            "str_null_required_is_sql_null",
            vec![f("s", "s", Str, true)],
            None,
            br#"{"s":null}"#,
            refused(RefusalReason::MissingRequired, Some("s")),
        ),
        case(
            "required_absent_is_filtered",
            vec![f("i", "i", Int, true)],
            None,
            br#"{"s":"x"}"#,
            refused(RefusalReason::MissingRequired, Some("i")),
        ),
        case(
            "required_int_as_string_is_filtered",
            vec![f("i", "i", Int, true)],
            None,
            br#"{"i":"42"}"#,
            refused(RefusalReason::WrongType, Some("i")),
        ),
        case(
            "required_str_as_bool_is_filtered",
            vec![f("s", "s", Str, true)],
            None,
            br#"{"s":true}"#,
            refused(RefusalReason::WrongType, Some("s")),
        ),
        case(
            "required_bool_as_number_is_filtered",
            vec![f("b", "b", Bool, true)],
            None,
            br#"{"b":1}"#,
            refused(RefusalReason::WrongType, Some("b")),
        ),
        case(
            "required_unixms_as_string_is_filtered",
            vec![f("ms", "ms", UnixMs, true)],
            None,
            br#"{"ms":"1700000000123"}"#,
            refused(RefusalReason::WrongType, Some("ms")),
        ),
        case(
            "required_timestamp_as_number_is_filtered",
            vec![f("tz", "tz", TimestampTz, true)],
            None,
            br#"{"tz":1700000000}"#,
            refused(RefusalReason::WrongType, Some("tz")),
        ),
        case(
            "required_json_absent_is_filtered",
            vec![f("j", "j", Json, true)],
            None,
            br#"{"x":1}"#,
            refused(RefusalReason::MissingRequired, Some("j")),
        ),
        case(
            "non_object_payload_required_is_filtered",
            vec![f("s", "s", Str, true)],
            None,
            b"[1,2]",
            refused(RefusalReason::InvalidJson, None),
        ),
        case(
            "first_failing_field_sets_reason",
            vec![f("i", "i", Int, true), f("s", "s", Str, true)],
            None,
            br#"{"i":"x"}"#,
            refused(RefusalReason::WrongType, Some("i")),
        ),
        case(
            "optional_absent_is_null",
            vec![f("n", "n", Int, false), f("s", "s", Str, false)],
            None,
            br#"{}"#,
            row(vec![("n", None), ("s", None)]),
        ),
        case(
            "optional_null_value_is_null",
            vec![f("n", "n", Int, false)],
            None,
            br#"{"n":null}"#,
            row(vec![("n", None)]),
        ),
        case(
            "optional_int_as_string_drops_row",
            vec![f("n", "n", Int, false)],
            None,
            br#"{"n":"7"}"#,
            refused(RefusalReason::WrongType, Some("n")),
        ),
        case(
            "optional_json_any_value_kept",
            vec![f("j", "j", Json, false)],
            None,
            br#"{"j":"not-an-object"}"#,
            row(vec![(
                "j",
                Some(ParseValue::Json(
                    Value::String("not-an-object".into()).to_string(),
                )),
            )]),
        ),
        case(
            "nested_path_literal_key_absent",
            vec![f("a.b", "a.b", Int, false)],
            None,
            br#"{"a":{"b":1}}"#,
            row(vec![("a.b", None)]),
        ),
        case(
            "dotted_key_literal_matches",
            vec![f("a.b", "a.b", Int, true)],
            None,
            br#"{"a.b":1}"#,
            row(vec![("a.b", Some(ParseValue::Int(1)))]),
        ),
        case(
            "nested_object_as_json_projection",
            vec![f("a", "a", Json, true)],
            None,
            br#"{"a":{"b":1}}"#,
            row(vec![(
                "a",
                Some(ParseValue::Json(serde_json::json!({"b":1}).to_string())),
            )]),
        ),
        case(
            "quoted_apostrophe_key",
            vec![f("it's", "it's", Str, true)],
            None,
            br#"{"it's":"ok"}"#,
            row(vec![("it's", s("ok"))]),
        ),
        case(
            "quoted_double_quote_key",
            vec![f("we\"ird", "we\"ird", Str, true)],
            None,
            br#"{"we\"ird":"ok"}"#,
            row(vec![("we\"ird", s("ok"))]),
        ),
        case(
            "unicode_key",
            vec![f("naive", "naïve", Str, true)],
            None,
            "{\"naïve\":\"ok\"}".as_bytes(),
            row(vec![("naive", s("ok"))]),
        ),
        case(
            "key_valid_utf8",
            vec![f("s", "s", Str, true)],
            Some(b"machine-7"),
            br#"{"s":"x"}"#,
            row(vec![("<key>", s("machine-7"))]),
        ),
        case(
            "key_multibyte_utf8",
            vec![f("s", "s", Str, true)],
            Some("ñ-7".as_bytes()),
            br#"{"s":"x"}"#,
            row(vec![("<key>", s("ñ-7"))]),
        ),
        case(
            "key_absent_is_null",
            vec![f("s", "s", Str, true)],
            None,
            br#"{"s":"x"}"#,
            row(vec![("<key>", None)]),
        ),
        case(
            "key_invalid_utf8",
            vec![f("s", "s", Str, true)],
            Some(&[0xff, 0xfe]),
            br#"{"s":"x"}"#,
            refused(RefusalReason::InvalidKeyUtf8, Some("<key>")),
        ),
        case(
            "truncated_json",
            vec![f("s", "s", Str, true)],
            None,
            br#"{"s":"x""#,
            refused(RefusalReason::InvalidJson, None),
        ),
        case(
            "nan_literal_json",
            vec![f("f", "f", Float, true)],
            None,
            br#"{"f": NaN}"#,
            refused(RefusalReason::InvalidJson, None),
        ),
        case(
            "infinity_literal_json",
            vec![f("f", "f", Float, true)],
            None,
            br#"{"f": Infinity}"#,
            refused(RefusalReason::InvalidJson, None),
        ),
        case(
            "nan_as_string_is_wrong_type",
            vec![f("f", "f", Float, true)],
            None,
            br#"{"f":"NaN"}"#,
            refused(RefusalReason::WrongType, Some("f")),
        ),
        case(
            "trailing_garbage_json",
            vec![f("s", "s", Str, true)],
            None,
            br#"{"s":"x"} junk"#,
            refused(RefusalReason::InvalidJson, None),
        ),
        case(
            "empty_payload",
            vec![f("s", "s", Str, true)],
            None,
            b"",
            refused(RefusalReason::InvalidJson, None),
        ),
        case(
            "invalid_utf8_payload",
            vec![f("s", "s", Str, true)],
            None,
            &[0x7b, 0xff, 0x7d],
            refused(RefusalReason::InvalidJson, None),
        ),
        case(
            "u0000_escape_in_string",
            vec![f("s", "s", Str, true)],
            None,
            br#"{"s":"a\u0000b"}"#,
            refused(RefusalReason::CastError, Some("s")),
        ),
        case(
            "encrypted_field_projected_plaintext",
            vec![
                f("mode", "mode", Str, true),
                enc("note", "secret_note", Str, false),
            ],
            None,
            br#"{"mode":"run","secret_note":"hunter2"}"#,
            row(vec![
                ("mode", s("run")),
                ("note", Some(ParseValue::Json("\"hunter2\"".into()))),
            ]),
        ),
        case(
            "encrypted_optional_absent_is_null",
            vec![enc("note", "secret_note", Str, false)],
            None,
            br#"{}"#,
            row(vec![("note", None)]),
        ),
        case(
            "encrypted_required_absent_is_filtered",
            vec![enc("note", "secret_note", Str, true)],
            None,
            br#"{}"#,
            refused(RefusalReason::MissingRequired, Some("secret_note")),
        ),
        case(
            "encrypted_wrong_type_is_filtered",
            vec![enc("note", "secret_note", Str, true)],
            None,
            br#"{"secret_note":5}"#,
            refused(RefusalReason::WrongType, Some("secret_note")),
        ),
        case(
            "int_i64_max",
            vec![f("i", "i", Int, true)],
            None,
            br#"{"i":9223372036854775807}"#,
            row(vec![("i", Some(ParseValue::Int(i64::MAX)))]),
        ),
        case(
            "int_i64_min",
            vec![f("i", "i", Int, true)],
            None,
            br#"{"i":-9223372036854775808}"#,
            row(vec![("i", Some(ParseValue::Int(i64::MIN)))]),
        ),
        case(
            "int_above_i64_is_cast_error",
            vec![f("i", "i", Int, true)],
            None,
            br#"{"i":9223372036854775808}"#,
            refused(RefusalReason::CastError, Some("i")),
        ),
        case(
            "float_2_5_into_int_rounds_to_3",
            vec![f("i", "i", Int, true)],
            None,
            br#"{"i":2.5}"#,
            refused(RefusalReason::CastError, Some("i")),
        ),
        case(
            "float_neg_2_5_into_int_rounds_to_neg3",
            vec![f("i", "i", Int, true)],
            None,
            br#"{"i":-2.5}"#,
            refused(RefusalReason::CastError, Some("i")),
        ),
        case(
            "float_2_4999_into_int_rounds_to_2",
            vec![f("i", "i", Int, true)],
            None,
            br#"{"i":2.4999}"#,
            refused(RefusalReason::CastError, Some("i")),
        ),
        case(
            "exponent_1e3_into_int",
            vec![f("i", "i", Int, true)],
            None,
            br#"{"i":1e3}"#,
            row(vec![("i", Some(ParseValue::Int(1000)))]),
        ),
        case(
            "exponent_1e400_rejected_by_serde",
            vec![f("f", "f", Float, true)],
            None,
            br#"{"f":1e400}"#,
            refused(RefusalReason::InvalidJson, None),
        ),
        case(
            "float_max_into_float",
            vec![f("f", "f", Float, true)],
            None,
            br#"{"f":1e308}"#,
            row(vec![("f", Some(ParseValue::Float(1e308)))]),
        ),
        case(
            "int_2_pow_53_plus_1_into_float",
            vec![f("f", "f", Float, true)],
            None,
            br#"{"f":9007199254740993}"#,
            refused(RefusalReason::CastError, Some("f")),
        ),
        case(
            "unix_ms_negative",
            vec![f("ms", "ms", UnixMs, true)],
            None,
            br#"{"ms":-1500}"#,
            row(vec![("ms", Some(ParseValue::TimestampUs(-1_500_000)))]),
        ),
        case(
            "unix_ms_fraction",
            vec![f("ms", "ms", UnixMs, true)],
            None,
            br#"{"ms":1700000000123.4}"#,
            row(vec![(
                "ms",
                Some(ParseValue::TimestampUs(1_700_000_000_123_400)),
            )]),
        ),
        case(
            "unix_s_negative",
            vec![f("sec", "sec", UnixS, true)],
            None,
            br#"{"sec":-1}"#,
            row(vec![("sec", Some(ParseValue::TimestampUs(-1_000_000)))]),
        ),
        case(
            "unix_s_fraction",
            vec![f("sec", "sec", UnixS, true)],
            None,
            br#"{"sec":1.5}"#,
            row(vec![("sec", Some(ParseValue::TimestampUs(1_500_000)))]),
        ),
        case(
            "unix_ms_huge_is_cast_error",
            vec![f("ms", "ms", UnixMs, true)],
            None,
            br#"{"ms":1e18}"#,
            refused(RefusalReason::CastError, Some("ms")),
        ),
    ];
    for case in cases {
        check_case(case);
    }
    let tz = |name, text: &str, expect| {
        let payload = format!(r#"{{"tz":"{text}"}}"#);
        check_case(case(
            name,
            vec![f("tz", "tz", TimestampTz, true)],
            None,
            payload.as_bytes(),
            expect,
        ));
    };
    tz(
        "ts_z_suffix",
        "2026-11-21T10:00:00Z",
        row(vec![(
            "tz",
            Some(ParseValue::TimestampUs(TS_2026_11_21_10)),
        )]),
    );
    tz(
        "ts_plus_02_colon",
        "2026-11-21T12:00:00+02:00",
        row(vec![(
            "tz",
            Some(ParseValue::TimestampUs(TS_2026_11_21_10)),
        )]),
    );
    tz(
        "ts_plus_02_compact",
        "2026-11-21T12:00:00+0200",
        row(vec![(
            "tz",
            Some(ParseValue::TimestampUs(TS_2026_11_21_10)),
        )]),
    );
    tz(
        "ts_minus_05",
        "2026-11-21T05:00:00-05:00",
        row(vec![(
            "tz",
            Some(ParseValue::TimestampUs(TS_2026_11_21_10)),
        )]),
    );
    tz(
        "ts_no_offset_as_utc",
        "2026-11-21T10:00:00",
        row(vec![(
            "tz",
            Some(ParseValue::TimestampUs(TS_2026_11_21_10)),
        )]),
    );
    tz(
        "ts_space_separator_z",
        "2026-11-21 10:00:00Z",
        row(vec![(
            "tz",
            Some(ParseValue::TimestampUs(TS_2026_11_21_10)),
        )]),
    );
    tz(
        "ts_fraction_250ms",
        "2026-11-21T10:00:00.250Z",
        row(vec![(
            "tz",
            Some(ParseValue::TimestampUs(TS_2026_11_21_10 + 250_000)),
        )]),
    );
    tz(
        "ts_leap_day",
        "2024-02-29T00:00:00Z",
        row(vec![(
            "tz",
            Some(ParseValue::TimestampUs(1_709_164_800_000_000)),
        )]),
    );
    tz(
        "ts_feb_30_cast_error",
        "2026-02-30T00:00:00Z",
        refused(RefusalReason::CastError, Some("tz")),
    );
    tz(
        "ts_garbage_cast_error",
        "not-a-time",
        refused(RefusalReason::CastError, Some("tz")),
    );
    tz(
        "ts_date_only_cast_error",
        "2026-11-21",
        refused(RefusalReason::CastError, Some("tz")),
    );
}

fn check_case(case: Case<'_>) {
    let projection = Projection {
        label: FROM.into(),
        key_column: Some("<key>".into()),
        fields: case.fields,
    };
    let actual = project(&projection, case.key, case.payload);
    match case.expected {
        Expected::Refused(expected) => assert_eq!(actual.unwrap_err(), expected, "{}", case.name),
        Expected::Row(expected) => {
            let row = actual.unwrap_or_else(|error| panic!("{}: {error:?}", case.name));
            let names: Vec<_> = row.cells.iter().map(|cell| cell.column.as_str()).collect();
            let columns: Vec<_> = projection
                .fields
                .iter()
                .map(|field| field.column.as_str())
                .chain(["<key>"])
                .collect();
            assert_eq!(names, columns, "{}", case.name);
            for (col, expected_value) in expected {
                let cell = row.cells.iter().find(|cell| cell.column == col).unwrap();
                assert_eq!(cell.value, expected_value, "{} field {col}", case.name);
            }
            for (field, cell) in projection.fields.iter().zip(&row.cells) {
                assert_eq!(
                    cell.encrypt, field.encrypted,
                    "{} field {}",
                    case.name, field.column
                );
            }
            assert_eq!(
                row.key.as_deref(),
                case.key.map(|key| str::from_utf8(key).unwrap()),
                "{}",
                case.name
            );
        }
    }
}

#[test]
fn record_id_stability_and_canonical_bytes() {
    let mut projection = Projection {
        label: FROM.into(),
        key_column: None,
        fields: vec![f("s", "s", FieldType::Str, true)],
    };
    let id = |projection: &Projection, payload: &str| {
        project(projection, None, payload.as_bytes())
            .unwrap()
            .record_id
    };
    for (left, right) in [
        (r#"{"s":"x","n":1}"#, "{\n \"s\" : \"x\" ,\n \"n\":1\n}"),
        (r#"{"s":"x","n":1}"#, r#"{"n":1,"s":"x"}"#),
        (
            r#"{"s":"x","o":{"b":1,"a":2}}"#,
            r#"{"s":"x","o":{"a":2,"b":1}}"#,
        ),
        (r#"{"s":"\u00e9"}"#, r#"{"s":"é"}"#),
        (r#"{"s":"a","s":"b"}"#, r#"{"s":"b"}"#),
        (
            r#"{"s":"x","o":{"a":[{"z":1,"z":2,"k":"\/"}]}}"#,
            r#"{"o":{"a":[{"k":"/","z":2}]},"s":"x"}"#,
        ),
    ] {
        assert_eq!(id(&projection, left), id(&projection, right), "{left}");
    }
    for (left, right) in [
        (r#"{"s":"x","n":1}"#, r#"{"s":"x","n":1.0}"#),
        (r#"{"s":"x","n":1000}"#, r#"{"s":"x","n":1e3}"#),
        (r#"{"s":"x","n":1E+03}"#, r#"{"s":"x","n":1e3}"#),
        (r#"{"s":"x","n":-0}"#, r#"{"s":"x","n":0}"#),
    ] {
        assert_ne!(id(&projection, left), id(&projection, right), "{left}");
    }

    let plain = id(&projection, r#"{"s":"x"}"#);
    assert_eq!(plain, "8475544180caa06a65c0503096156112");
    projection
        .fields
        .push(enc("secret", "secret", FieldType::Str, false));
    assert_eq!(id(&projection, r#"{"s":"x","secret":"A"}"#), plain);
    assert_eq!(id(&projection, r#"{"s":"x","secret":"B"}"#), plain);
    assert_ne!(id(&projection, r#"{"s":"y","secret":"A"}"#), plain);

    projection.label = "other_table".into();
    assert_ne!(id(&projection, r#"{"s":"x"}"#), plain);
    projection.key_column = Some("key".into());
    let payload = br#"{"s":"x"}"#;
    let first = project(&projection, Some(b"a"), payload).unwrap();
    let second = project(&projection, Some(b"b"), payload).unwrap();
    assert_eq!(first.record_id, second.record_id);
    assert_eq!(first.cells[2].column, "key");
    assert!(!first.cells[2].encrypt);
}

#[test]
fn numeric_casts_and_timestamp_bounds() {
    use FieldType::*;
    use ParseValue::TimestampUs;

    for (ty, payload, micros) in [
        (UnixMs, r#"{"t":0.0005}"#, 0),
        (UnixMs, r#"{"t":-0.0015}"#, -2),
        (UnixMs, r#"{"t":1.000500000000000000001}"#, 1_001),
        (UnixS, r#"{"t":0.0000005}"#, 0),
        (UnixS, r#"{"t":0.0000015}"#, 2),
        (UnixS, r#"{"t":-0.0000025}"#, -2),
        (UnixS, r#"{"t":-62135596800.000000}"#, TS_MIN_US),
        (UnixS, r#"{"t":253402300799.999999}"#, TS_MAX_US),
        (TimestampTz, r#"{"t":"0001-01-01T00:00:00Z"}"#, TS_MIN_US),
        (
            TimestampTz,
            r#"{"t":"9999-12-31T23:59:59.999999Z"}"#,
            TS_MAX_US,
        ),
    ] {
        check_case(case(
            "timestamp",
            vec![f("timestamp", "t", ty, true)],
            None,
            payload.as_bytes(),
            row(vec![("timestamp", Some(TimestampUs(micros)))]),
        ));
    }

    for (ty, payload) in [
        (UnixMs, r#"{"t":253402300800000}"#),
        (UnixS, r#"{"t":-62135596800.000001}"#),
        (TimestampTz, r#"{"t":"0001-01-01T00:00:00+00:01"}"#),
        (TimestampTz, r#"{"t":"9999-12-31T23:59:59.9999999Z"}"#),
        (TimestampTz, r#"{"t":"2026-11-21T10:00:00.0000000001Z"}"#),
        (Int, r#"{"t":9223372036854775808.0}"#),
        (Int, r#"{"t":1.00000000000000000001}"#),
        (Float, r#"{"t":9.007199254740993e15}"#),
        (Float, r#"{"t":1000000000000000100.0}"#),
    ] {
        check_case(case(
            payload,
            vec![f("timestamp", "t", ty, true)],
            None,
            payload.as_bytes(),
            refused(RefusalReason::CastError, Some("t")),
        ));
    }

    check_case(case(
        "exact large integer into float",
        vec![f("f", "f", Float, true)],
        None,
        br#"{"f":1000000000000000128}"#,
        row(vec![(
            "f",
            Some(ParseValue::Float(1_000_000_000_000_000_128_u64 as f64)),
        )]),
    ));
    check_case(case(
        "integer spelling with exponent",
        vec![f("i", "i", Int, true)],
        None,
        br#"{"i":92233720368547758070e-1}"#,
        row(vec![("i", Some(ParseValue::Int(i64::MAX)))]),
    ));
}

#[test]
fn refusals_name_the_first_field_and_do_not_accept_stored_nul() {
    use FieldType::*;
    for (fields, payload, key, expected) in [
        (
            vec![f("n", "first", Int, true), f("s", "second", Str, true)],
            br#"{"first":2.5,"second":false}"#.as_slice(),
            Some([0xff].as_slice()),
            refused(RefusalReason::CastError, Some("first")),
        ),
        (
            vec![f("j", "json", Json, false)],
            br#"{"json":{"a":[{"\u0000":"x"}]}}"#.as_slice(),
            None,
            refused(RefusalReason::CastError, Some("json")),
        ),
        (
            vec![f("j", "json", Json, false)],
            br#"{"json":["a\u0000b"]}"#.as_slice(),
            None,
            refused(RefusalReason::CastError, Some("json")),
        ),
        (
            vec![f("unused", "unused", Json, false)],
            b"{}".as_slice(),
            Some(b"bad\0key".as_slice()),
            refused(RefusalReason::CastError, Some("<key>")),
        ),
        (
            vec![f("unused", "unused", Json, false)],
            br#"{"x":1e400,"x":0}"#.as_slice(),
            None,
            refused(RefusalReason::InvalidJson, None),
        ),
    ] {
        check_case(case("refusal", fields, key, payload, expected));
    }

    let mut projection = Projection {
        label: FROM.into(),
        key_column: None,
        fields: vec![f("j", "json", Json, false)],
    };
    let row = project(&projection, Some(&[0xff]), br#"{"json":null}"#).unwrap();
    assert_eq!(row.key, None);
    assert_eq!(
        row.cells,
        vec![ParseCell {
            column: "j".into(),
            value: None,
            encrypt: false
        }]
    );

    projection.fields[0].required = true;
    let row = project(
        &projection,
        None,
        br#"{"json":{"z":1E-02,"a":[{"\u00e9":"x","a":-0}]}}"#,
    )
    .unwrap();
    assert_eq!(
        row.cells[0].value,
        Some(ParseValue::Json(
            r#"{"a":[{"a":-0,"é":"x"}],"z":1E-02}"#.into()
        ))
    );
}

#[test]
fn encrypted_cell_holds_the_source_value_as_sent() {
    use FieldType::*;
    for (ty, payload, text) in [
        (Str, r#"{"v":"a\u00e9"}"#, r#""aé""#),
        (Int, r#"{"v":42}"#, "42"),
        (Float, r#"{"v":1.50}"#, "1.50"),
        (Bool, r#"{"v":true}"#, "true"),
        (
            Json,
            r#"{"v":{"b":[1,2],"a":null}}"#,
            r#"{"a":null,"b":[1,2]}"#,
        ),
        (UnixMs, r#"{"v":1763805600000}"#, "1763805600000"),
        (UnixS, r#"{"v":1763805600}"#, "1763805600"),
        (
            TimestampTz,
            r#"{"v":"2026-11-22T10:00:00+01:00"}"#,
            r#""2026-11-22T10:00:00+01:00""#,
        ),
    ] {
        check_case(case(
            "encrypted_source_value",
            vec![enc("v", "v", ty, true)],
            None,
            payload.as_bytes(),
            row(vec![("v", Some(ParseValue::Json(text.to_owned())))]),
        ));
    }
    for payload in [r#"{"v":"2026-11-22"}"#, r#"{"v":5}"#, "{}"] {
        let projection = Projection {
            label: FROM.into(),
            key_column: None,
            fields: vec![enc("v", "v", TimestampTz, true)],
        };
        let refusal = project(&projection, None, payload.as_bytes()).unwrap_err();
        assert_eq!(refusal.field.as_deref(), Some("v"), "{payload}");
    }
}
