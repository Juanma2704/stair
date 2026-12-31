// SPDX-License-Identifier: Apache-2.0
//! `stair_meta` DDL and dead-letter payload codec.

use crate::write::{Reason, StoredPayload};

pub(super) const CREATE_SCHEMA: &str = "CREATE SCHEMA IF NOT EXISTS stair_meta";

/// Provisioned claim: the three tables the sink needs, found in `pg_catalog`.
/// Reads no table the writer role may not read, and runs no DDL.
pub(super) const PROVISIONED_META_COUNT: &str = "\
SELECT count(*) FROM pg_catalog.pg_class AS c \
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace \
WHERE n.nspname = 'stair_meta' AND c.relkind = 'r' \
  AND c.relname IN ('writer_progress', 'dead_letter', 'table_binding')";

/// Tables [`PROVISIONED_META_COUNT`] counts.
pub(super) const PROVISIONED_META_TABLES: i64 = 3;

pub(super) const CREATE_PROGRESS: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.writer_progress (
  writer text NOT NULL, stream text NOT NULL, partition int NOT NULL,
  position bigint, epoch bigint NOT NULL, incarnation bigint NOT NULL,
  boundary bytea, boundary_instance bytea, boundary_ordinal bytea,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (writer, stream, partition))";

// P12.36 PD4: set while an egress writer seeds its destination table; the boundary columns then
// hold the seed watermark `W`. The bootstrap and the provisioned DDL both run this statement.
pub(super) const ADD_SEEDING: &str = "\
ALTER TABLE stair_meta.writer_progress \
ADD COLUMN IF NOT EXISTS seeding boolean NOT NULL DEFAULT false";

pub(super) const CREATE_LETTER: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.dead_letter (
  writer text NOT NULL, stream text NOT NULL, partition int NOT NULL,
  position bytea NOT NULL, tbl text NOT NULL,
  reason text NOT NULL, timestamp_ms bigint NOT NULL,
  key_kind text, key jsonb, key_raw bytea,
  value_kind text, value jsonb, value_raw bytea,
  held boolean NOT NULL DEFAULT false,
  bytes bigint NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
  field text,
  PRIMARY KEY (writer, stream, partition, position, tbl))";

// One row per Stair Table of the org: its relation and, for a Lake table, its
// stream. Written by the controller's apply, read by the sink writer and the
// Table API role (P12.24 § 1.1).
pub(super) const CREATE_TABLE_BINDING: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.table_binding (
  table_id bytea PRIMARY KEY, relation text NOT NULL,
  definition_version bigint NOT NULL, stream text,
  retired_at timestamptz NULL)";

// Written only by the org's Table API role, never by the sink (A-60). A row
// exists only for a request that carried an idempotency key.
pub(super) const CREATE_TABLE_API_REQUEST: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.table_api_request (
  principal text NOT NULL, acting_for text NOT NULL DEFAULT '',
  request_key text NOT NULL, request_hash bytea NOT NULL,
  result jsonb, created_at timestamptz NOT NULL,
  PRIMARY KEY (principal, acting_for, request_key))";

// The Lake key index (P12.37 PD14): data file paths interned once per table, one row per
// live key, and the snapshot the index reflects.
pub(super) const CREATE_KEY_FILE: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.lake_key_file (
  table_id bytea NOT NULL, file_id bigint GENERATED ALWAYS AS IDENTITY, path text NOT NULL,
  PRIMARY KEY (table_id, file_id), UNIQUE (table_id, path))";

pub(super) const CREATE_KEY_INDEX: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.lake_key_index (
  table_id bytea NOT NULL, key bytea NOT NULL, file_id bigint NOT NULL, pos bigint NOT NULL,
  PRIMARY KEY (table_id, key), UNIQUE (table_id, file_id, pos),
  FOREIGN KEY (table_id, file_id) REFERENCES stair_meta.lake_key_file (table_id, file_id))";

pub(super) const CREATE_KEY_HEAD: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.lake_key_head (
  table_id bytea PRIMARY KEY, snapshot_id bigint NOT NULL)";

// One row per run of a scheduled function or a pipeline (P12.46 SA4). `super::schedule` holds
// every statement on it and on `schedule_slot`.
pub(super) const CREATE_RUN: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.run (
  run_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  kind text NOT NULL, name text NOT NULL, args jsonb,
  cause text NOT NULL, caused_by text, asked_by text,
  status text NOT NULL, attempts int NOT NULL DEFAULT 0,
  due_at timestamptz NOT NULL, next_attempt_at timestamptz NOT NULL,
  views jsonb, error_code text, error_detail text,
  started_at timestamptz, finished_at timestamptz)";

pub(super) const CREATE_RUN_OPEN: &str = "\
CREATE INDEX IF NOT EXISTS run_open ON stair_meta.run (kind, next_attempt_at) \
WHERE finished_at IS NULL";

pub(super) const CREATE_RUN_FINISHED: &str = "\
CREATE INDEX IF NOT EXISTS run_finished ON stair_meta.run (finished_at) \
WHERE finished_at IS NOT NULL";

pub(super) const CREATE_SCHEDULE_SLOT: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.schedule_slot (
  kind text NOT NULL, name text NOT NULL,
  declaration text NOT NULL,
  last_slot timestamptz, skipped bigint NOT NULL DEFAULT 0,
  positions jsonb NOT NULL DEFAULT '{}', waiting_for text,
  PRIMARY KEY (kind, name))";

// PgLog tables (program § 2). Created with the other meta tables so a Lake
// table on the `pg` backend finds them; only `PgLog` reads and writes them.
pub(super) const CREATE_LOG_STREAM: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.log_stream (
  stream text PRIMARY KEY, instance bytea NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(), dropped_at timestamptz NULL)";

pub(super) const CREATE_LOG_COUNTER: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.log_counter (
  stream text NOT NULL REFERENCES stair_meta.log_stream, partition int NOT NULL,
  next_seq bigint NOT NULL, start_seq bigint NOT NULL, inline_bytes bigint NOT NULL,
  PRIMARY KEY (stream, partition))";

pub(super) const CREATE_LOG_FILE: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.log_file (
  file_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  object_key text NOT NULL UNIQUE, refs int NOT NULL)";

pub(super) const CREATE_LOG_ENTRY: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.log_entry (
  stream text NOT NULL, partition int NOT NULL,
  first_seq bigint NOT NULL, last_seq bigint NOT NULL,
  entry_id bytea NOT NULL, append_id bytea NOT NULL UNIQUE,
  inline bytea NULL, file_id bigint NULL REFERENCES stair_meta.log_file,
  file_offset bigint NULL, file_len bigint NULL,
  committed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (stream, partition, first_seq),
  CHECK ((inline IS NULL) <> (file_id IS NULL)))";

pub(super) const CREATE_LOG_PROGRESS: &str = "\
CREATE TABLE IF NOT EXISTS stair_meta.log_progress (
  consumer text NOT NULL, stream text NOT NULL, partition int NOT NULL,
  boundary bytea NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, stream, partition))";

// `::text::jsonb` keeps the bind text. `$n::jsonb` types the parameter as jsonb,
// and `Option<String>` cannot bind jsonb.
pub(super) const LETTER_INSERT: &str = "\
INSERT INTO stair_meta.dead_letter (
  writer, stream, partition, position, tbl, reason, timestamp_ms,
  key_kind, key, key_raw, value_kind, value, value_raw, bytes, field
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9::text::jsonb, $10, $11, $12::text::jsonb, $13, $14, $15
) ON CONFLICT DO NOTHING";

pub(super) struct PayloadCols {
    pub kind: Option<String>,
    pub json: Option<String>,
    pub raw: Option<Vec<u8>>,
}

pub(super) fn reason_label(reason: Reason) -> &'static str {
    match reason {
        Reason::MissingRequired => "missing_required",
        Reason::WrongType => "wrong_type",
        Reason::InvalidJson => "invalid_json",
        Reason::InvalidKeyUtf8 => "invalid_key_utf8",
        Reason::CastError => "cast_error",
        Reason::ParseFailure => "parse_failure",
        Reason::MissingRequiredField => "missing_required_field",
        Reason::ForeignOrg => "foreign_org",
        Reason::BadEncoding => "bad_encoding",
        Reason::TombstoneNotDelete => "tombstone_not_delete",
        Reason::UnboundTable => "unbound_table",
        Reason::InvalidIdentifier => "invalid_identifier",
        Reason::RowShape => "row_shape",
        Reason::NullKey => "null_key",
        Reason::BadKey => "bad_key",
    }
}

pub(super) fn encode_payload(payload: Option<&StoredPayload>) -> PayloadCols {
    match payload {
        None => PayloadCols {
            kind: None,
            json: None,
            raw: None,
        },
        Some(StoredPayload::Bytes(bytes)) => PayloadCols {
            kind: Some("bytes".to_owned()),
            json: None,
            raw: Some(bytes.clone()),
        },
        Some(StoredPayload::Str(text)) => PayloadCols {
            kind: Some("str".to_owned()),
            json: Some(json_string(text)),
            raw: None,
        },
        Some(StoredPayload::Int(value)) => PayloadCols {
            kind: Some("int".to_owned()),
            json: Some(value.to_string()),
            raw: None,
        },
        Some(StoredPayload::Double(value)) => PayloadCols {
            kind: Some("double".to_owned()),
            json: None,
            raw: Some(value.to_be_bytes().to_vec()),
        },
        Some(StoredPayload::Json(text)) => PayloadCols {
            kind: Some("json".to_owned()),
            json: Some(text.clone()),
            raw: None,
        },
    }
}

/// Rebuild a payload from dead-letter columns. A NULL kind is absent.
pub fn decode_stored_payload(
    kind: Option<&str>,
    json: Option<&str>,
    raw: Option<&[u8]>,
) -> Result<Option<StoredPayload>, &'static str> {
    decode_payload(&PayloadCols {
        kind: kind.map(str::to_owned),
        json: json.map(str::to_owned),
        raw: raw.map(<[u8]>::to_vec),
    })
}

pub(super) fn decode_payload(cols: &PayloadCols) -> Result<Option<StoredPayload>, &'static str> {
    let Some(kind) = cols.kind.as_deref() else {
        return Ok(None);
    };
    match kind {
        "bytes" => cols
            .raw
            .clone()
            .map(StoredPayload::Bytes)
            .map(Some)
            .ok_or("payload"),
        "str" => parse_json_string(cols.json.as_deref().unwrap_or(""))
            .map(StoredPayload::Str)
            .map(Some)
            .ok_or("payload"),
        "int" => cols
            .json
            .as_deref()
            .unwrap_or("")
            .parse::<i32>()
            .map(StoredPayload::Int)
            .map(Some)
            .map_err(|_| "payload"),
        "double" => {
            let raw = cols.raw.as_deref().ok_or("payload")?;
            let bytes: [u8; 8] = raw.try_into().map_err(|_| "payload")?;
            Ok(Some(StoredPayload::Double(f64::from_be_bytes(bytes))))
        }
        "json" => cols
            .json
            .clone()
            .map(StoredPayload::Json)
            .map(Some)
            .ok_or("payload"),
        _ => Err("payload"),
    }
}

/// Encoded key length plus encoded value length. Absent is zero.
pub(super) fn letter_bytes(key: Option<&StoredPayload>, value: Option<&StoredPayload>) -> i64 {
    encoded_len(key).saturating_add(encoded_len(value))
}

fn encoded_len(payload: Option<&StoredPayload>) -> i64 {
    let len = match payload {
        None => 0,
        Some(StoredPayload::Bytes(bytes)) => bytes.len(),
        Some(StoredPayload::Str(text)) => text.len(),
        Some(StoredPayload::Int(value)) => value.to_string().len(),
        Some(StoredPayload::Double(_)) => 8,
        Some(StoredPayload::Json(text)) => text.len(),
    };
    i64::try_from(len).unwrap_or(i64::MAX)
}

fn json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn parse_json_string(text: &str) -> Option<String> {
    let mut chars = text.chars();
    if chars.next() != Some('"') {
        return None;
    }
    let mut out = String::new();
    while let Some(c) = chars.next() {
        match c {
            '"' => return chars.next().is_none().then_some(out),
            '\\' => match chars.next()? {
                '"' => out.push('"'),
                '\\' => out.push('\\'),
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                'u' => {
                    let mut hex = String::new();
                    for _ in 0..4 {
                        hex.push(chars.next()?);
                    }
                    let code = u32::from_str_radix(&hex, 16).ok()?;
                    out.push(char::from_u32(code)?);
                }
                _ => return None,
            },
            c => out.push(c),
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_letters_keep_reason_and_field() {
        for (reason, label) in [
            (Reason::MissingRequired, "missing_required"),
            (Reason::WrongType, "wrong_type"),
            (Reason::InvalidJson, "invalid_json"),
            (Reason::InvalidKeyUtf8, "invalid_key_utf8"),
            (Reason::CastError, "cast_error"),
        ] {
            assert_eq!(reason_label(reason), label);
        }
        let parameters: Vec<_> = LETTER_INSERT
            .split('$')
            .skip(1)
            .map(|part| {
                part.chars()
                    .take_while(char::is_ascii_digit)
                    .collect::<String>()
            })
            .collect();
        assert_eq!(
            parameters,
            (1..=15).map(|n| n.to_string()).collect::<Vec<_>>()
        );
        assert!(LETTER_INSERT.contains("bytes, field"));
        assert!(
            CREATE_LETTER.contains("created_at timestamptz NOT NULL DEFAULT now(),\n  field text,")
        );
        assert!(
            super::super::provision::AUDIT_META
                .contains("created_at timestamp with time zone not null, field text'")
        );
    }

    fn roundtrip(payload: Option<StoredPayload>) -> Option<StoredPayload> {
        decode_payload(&encode_payload(payload.as_ref())).expect("decode")
    }

    fn same(got: Option<StoredPayload>, want: Option<StoredPayload>) {
        match (got, want) {
            (Some(StoredPayload::Double(left)), Some(StoredPayload::Double(right))) => {
                assert_eq!(left.to_bits(), right.to_bits());
            }
            (got, want) => assert_eq!(got, want),
        }
    }

    #[test]
    fn payload_encode_roundtrip() {
        let samples = [
            None,
            Some(StoredPayload::Bytes(vec![0, 255, 10])),
            Some(StoredPayload::Str("hi".to_owned())),
            Some(StoredPayload::Str("a\"b\\c".to_owned())),
            Some(StoredPayload::Int(7)),
            Some(StoredPayload::Int(-12)),
            Some(StoredPayload::Double(1.5)),
            Some(StoredPayload::Double(f64::NAN)),
            Some(StoredPayload::Double(f64::INFINITY)),
            Some(StoredPayload::Double(f64::NEG_INFINITY)),
            Some(StoredPayload::Json("null".to_owned())),
            Some(StoredPayload::Json("\"z\"".to_owned())),
        ];
        for sample in samples {
            same(roundtrip(sample.clone()), sample);
        }
        let absent = encode_payload(None);
        assert!(absent.kind.is_none());
        let json_null = encode_payload(Some(&StoredPayload::Json("null".to_owned())));
        assert_eq!(json_null.kind.as_deref(), Some("json"));
        assert_eq!(json_null.json.as_deref(), Some("null"));
        assert_eq!(
            letter_bytes(Some(&StoredPayload::Bytes(b"ab".to_vec())), None),
            2
        );
        assert_eq!(
            letter_bytes(
                Some(&StoredPayload::Str("hi".into())),
                Some(&StoredPayload::Int(7))
            ),
            3
        );
    }
}
