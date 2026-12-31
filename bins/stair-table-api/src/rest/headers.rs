// SPDX-License-Identifier: Apache-2.0
//! Prefer, Range, Accept, Content-Type, and Stair request headers.

use stair_table::{IdempotencyKey, Method, QueryFault, RecordFault, Refusal, TableError};
use stair_wire::header;

use super::error::{excluded, plain};
use crate::legacy;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedHeaders {
    pub prefs: Prefs,
    pub accept: AcceptOutcome,
    pub range: Option<RangeSpec>,
    pub json_body: bool,
    pub idempotency_key: Option<IdempotencyKey>,
    pub token: Option<String>,
    pub schema_revision: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Prefs {
    pub ret: Return,
    /// `Preference-Applied` echoes only what the client sent.
    pub ret_sent: bool,
    pub resolution: Option<Resolution>,
    pub count_exact: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Return {
    Minimal,
    Representation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resolution {
    Merge,
    Ignore,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcceptOutcome {
    Array,
    SingleObject,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RangeSpec {
    pub first: u64,
    pub last: Option<u64>,
}

pub fn parse_headers(headers: &[(&str, &str)], method: Method) -> Result<ParsedHeaders, Refusal> {
    parse_inner(headers, method).map_err(plain)
}

fn parse_inner(headers: &[(&str, &str)], method: Method) -> Result<ParsedHeaders, TableError> {
    let prefs = parse_prefer(headers)?;
    let accept = parse_accept(headers)?;
    let range = if method == Method::Get {
        parse_range(headers)?
    } else {
        None
    };
    let json_body = json_content_type(headers, method)?;
    let idempotency_key = if matches!(method, Method::Get | Method::Head) {
        None
    } else {
        parse_idempotency(headers)?
    };
    Ok(ParsedHeaders {
        prefs,
        accept,
        range,
        json_body,
        idempotency_key,
        token: first(headers, header::POSITION_TOKEN)
            .or_else(|| first(headers, legacy::TOKEN_HEADER))
            .map(str::to_owned),
        schema_revision: parse_revision(headers)?,
    })
}

fn parse_prefer(headers: &[(&str, &str)]) -> Result<Prefs, TableError> {
    let joined = joined(headers, header::PREFER);
    let mut ret = Return::Minimal;
    let mut resolution = None;
    let mut count_exact = false;
    let mut saw_return = false;
    let mut saw_resolution = false;
    let mut saw_count = false;
    for item in joined.split(',') {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        let (key, value) = split_pref(item);
        match key {
            "return" if !saw_return => {
                saw_return = true;
                ret = match value {
                    "minimal" => Return::Minimal,
                    "representation" => Return::Representation,
                    "headers-only" => return Err(excluded()),
                    _ => return Err(unknown()),
                };
            }
            "resolution" if !saw_resolution => {
                saw_resolution = true;
                resolution = Some(match value {
                    "merge-duplicates" => Resolution::Merge,
                    "ignore-duplicates" => Resolution::Ignore,
                    _ => return Err(unknown()),
                });
            }
            "count" if !saw_count => {
                saw_count = true;
                match value {
                    "exact" => count_exact = true,
                    "planned" | "estimated" => return Err(excluded()),
                    _ => return Err(unknown()),
                }
            }
            "return" | "resolution" | "count" => {}
            "tx" | "max-affected" | "handling" | "missing" | "timezone" => {
                return Err(excluded());
            }
            _ => return Err(unknown()),
        }
    }
    Ok(Prefs {
        ret,
        ret_sent: saw_return,
        resolution,
        count_exact,
    })
}

fn split_pref(item: &str) -> (&str, &str) {
    match item.split_once('=') {
        Some((key, value)) => (key.trim(), value.trim()),
        None => (item, ""),
    }
}

fn parse_accept(headers: &[(&str, &str)]) -> Result<AcceptOutcome, TableError> {
    let joined = joined(headers, "accept");
    if joined.trim().is_empty() {
        return Ok(AcceptOutcome::Array);
    }
    for part in joined.split(',') {
        let media = media_type(part);
        if media.is_empty() {
            continue;
        }
        match media {
            "*/*" | "application/*" | "application/json" => {
                return Ok(AcceptOutcome::Array);
            }
            "application/vnd.pgrst.object+json" | "application/vnd.pgrst.object" => {
                return Ok(AcceptOutcome::SingleObject);
            }
            _ => return Err(excluded()),
        }
    }
    Ok(AcceptOutcome::Array)
}

fn parse_range(headers: &[(&str, &str)]) -> Result<Option<RangeSpec>, TableError> {
    let Some(raw) = first(headers, "range") else {
        return Ok(None);
    };
    let Some((first_raw, last_raw)) = raw.split_once('-') else {
        return Ok(None);
    };
    if first_raw.is_empty() || !first_raw.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(None);
    }
    if !last_raw.is_empty() && !last_raw.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(None);
    }
    let first = first_raw.parse::<u64>().map_err(|_| malformed())?;
    let last = if last_raw.is_empty() {
        None
    } else {
        Some(last_raw.parse::<u64>().map_err(|_| malformed())?)
    };
    if let Some(last) = last
        && last < first
    {
        return Err(malformed());
    }
    Ok(Some(RangeSpec { first, last }))
}

fn json_content_type(headers: &[(&str, &str)], method: Method) -> Result<bool, TableError> {
    let Some(raw) = first(headers, "content-type") else {
        return Ok(true);
    };
    let media = media_type(raw);
    let charset = charset_of(raw);
    let json = media == "application/json"
        && match charset {
            None => true,
            Some(cs) => cs.eq_ignore_ascii_case("utf-8"),
        };
    if matches!(method, Method::Post | Method::Patch) && !json {
        return Err(TableError::InvalidRecord {
            row: None,
            reason: RecordFault::MediaType,
        });
    }
    Ok(json)
}

fn parse_idempotency(headers: &[(&str, &str)]) -> Result<Option<IdempotencyKey>, TableError> {
    let Some(raw) = first(headers, header::IDEMPOTENCY_KEY) else {
        return Ok(None);
    };
    IdempotencyKey::parse(raw).map(Some)
}

fn parse_revision(headers: &[(&str, &str)]) -> Result<Option<u64>, TableError> {
    let Some(raw) = first(headers, header::SCHEMA_REVISION)
        .or_else(|| first(headers, legacy::SCHEMA_REVISION_HEADER))
    else {
        return Ok(None);
    };
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad_key());
    }
    raw.parse::<u64>().map(Some).map_err(|_| bad_key())
}

fn media_type(raw: &str) -> &str {
    raw.split(';')
        .next()
        .unwrap_or(raw)
        .trim()
        .trim_start_matches('\u{feff}')
}

fn charset_of(raw: &str) -> Option<&str> {
    raw.split(';').skip(1).find_map(|part| {
        let part = part.trim();
        let (key, value) = part.split_once('=')?;
        if key.trim().eq_ignore_ascii_case("charset") {
            Some(value.trim().trim_matches('"'))
        } else {
            None
        }
    })
}

/// Every header named `name`, as one comma-separated list (RFC 9110 § 5.3).
fn joined(headers: &[(&str, &str)], name: &str) -> String {
    headers
        .iter()
        .filter(|(key, _)| eq_header(key, name))
        .map(|(_, value)| *value)
        .collect::<Vec<_>>()
        .join(",")
}

fn first<'a>(headers: &'a [(&str, &str)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| eq_header(key, name))
        .map(|(_, value)| *value)
}

fn eq_header(name: &str, want: &str) -> bool {
    name.eq_ignore_ascii_case(want)
}

fn unknown() -> TableError {
    TableError::InvalidQuery {
        fault: QueryFault::UnknownOperator,
    }
}

fn malformed() -> TableError {
    TableError::InvalidQuery {
        fault: QueryFault::Malformed { position: 0 },
    }
}

fn bad_key() -> TableError {
    TableError::InvalidRecord {
        row: None,
        reason: RecordFault::BadKey,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stair_table::Unsupported;

    #[test]
    fn prefer_first_wins_excluded_unknown() {
        let got = parse_headers(
            &[("Prefer", "return=representation, return=minimal")],
            Method::Get,
        )
        .unwrap();
        assert_eq!(got.prefs.ret, Return::Representation);

        let two = parse_headers(
            &[
                ("prefer", "return=minimal"),
                ("Prefer", "return=representation"),
            ],
            Method::Post,
        )
        .unwrap();
        assert_eq!(two.prefs.ret, Return::Minimal);

        let excluded =
            parse_headers(&[("Prefer", "return=headers-only")], Method::Get).unwrap_err();
        assert!(matches!(
            excluded.error,
            TableError::NotSupported {
                what: Unsupported::Excluded
            }
        ));

        let unknown = parse_headers(&[("Prefer", "foo=bar")], Method::Get).unwrap_err();
        assert!(matches!(
            unknown.error,
            TableError::InvalidQuery {
                fault: QueryFault::UnknownOperator
            }
        ));
        let bad_value = parse_headers(&[("Prefer", "return=repr")], Method::Get).unwrap_err();
        assert!(matches!(
            bad_value.error,
            TableError::InvalidQuery {
                fault: QueryFault::UnknownOperator
            }
        ));

        let deferred = parse_headers(
            &[("Prefer", "count=exact, resolution=ignore-duplicates")],
            Method::Post,
        )
        .unwrap();
        assert!(deferred.prefs.count_exact);
        assert_eq!(deferred.prefs.resolution, Some(Resolution::Ignore));
    }

    #[test]
    fn legacy_headers_are_still_read() {
        let parsed = parse_headers(
            &[("Cosmos-Token", "t"), ("Cosmos-Schema-Revision", "7")],
            Method::Get,
        )
        .unwrap();
        assert_eq!(parsed.token.as_deref(), Some("t"));
        assert_eq!(parsed.schema_revision, Some(7));
    }

    #[test]
    fn stair_revision_and_range_and_accept() {
        let ok = parse_headers(&[("Stair-Schema-Revision", "7")], Method::Get).unwrap();
        assert_eq!(ok.schema_revision, Some(7));

        let bad = parse_headers(&[("Stair-Schema-Revision", "nope")], Method::Get).unwrap_err();
        assert!(matches!(
            bad.error,
            TableError::InvalidRecord {
                reason: RecordFault::BadKey,
                ..
            }
        ));

        let range = parse_headers(&[("Range", "0-9")], Method::Get).unwrap();
        assert_eq!(
            range.range,
            Some(RangeSpec {
                first: 0,
                last: Some(9)
            })
        );
        let inverted = parse_headers(&[("Range", "9-0")], Method::Get).unwrap_err();
        assert!(matches!(
            inverted.error,
            TableError::InvalidQuery {
                fault: QueryFault::Malformed { .. }
            }
        ));
        let ignored = parse_headers(&[("Range", "bytes=0-9")], Method::Get).unwrap();
        assert_eq!(ignored.range, None);
        let write = parse_headers(&[("Range", "0-9")], Method::Post).unwrap();
        assert_eq!(write.range, None);

        let object = parse_headers(
            &[("Accept", "application/vnd.pgrst.object+json")],
            Method::Get,
        )
        .unwrap();
        assert_eq!(object.accept, AcceptOutcome::SingleObject);
        let csv = parse_headers(&[("Accept", "text/csv")], Method::Get).unwrap_err();
        assert!(matches!(
            csv.error,
            TableError::NotSupported {
                what: Unsupported::Excluded
            }
        ));
        let json = parse_headers(&[("Accept", "application/json")], Method::Get).unwrap();
        assert_eq!(json.accept, AcceptOutcome::Array);

        let ct = parse_headers(&[("Content-Type", "text/plain")], Method::Post).unwrap_err();
        assert!(matches!(
            ct.error,
            TableError::InvalidRecord {
                reason: RecordFault::MediaType,
                ..
            }
        ));
        assert_eq!(crate::rest::error::status_of(&ct.error), 415);
        let json_ct = parse_headers(
            &[("Content-Type", "application/json; charset=utf-8")],
            Method::Post,
        )
        .unwrap();
        assert!(json_ct.json_body);
    }
}
