// SPDX-License-Identifier: Apache-2.0
//! JSON shape to [`stair_table::Row`]. Schema checks live in `stair_table::check_rows`.

use stair_table::{Method, RecordFault, Refusal, Row, Scalar, TableError};

use super::error::{body_shape, plain};

pub struct BodyLimits {
    pub max_body_rows: usize,
    pub max_body_bytes: usize,
}

impl Default for BodyLimits {
    fn default() -> Self {
        Self {
            max_body_rows: 1_000,
            max_body_bytes: 1024 * 1024,
        }
    }
}

pub enum Body {
    Rows(Vec<Row>),
    Set(Row),
}

pub fn too_large(limit: usize) -> TableError {
    TableError::InvalidRecord {
        row: None,
        reason: RecordFault::TooLarge { limit },
    }
}

pub fn parse_body(bytes: &[u8], method: Method, limits: &BodyLimits) -> Result<Body, Refusal> {
    parse_inner(bytes, method, limits).map_err(plain)
}

fn parse_inner(bytes: &[u8], method: Method, limits: &BodyLimits) -> Result<Body, TableError> {
    if bytes.len() > limits.max_body_bytes {
        return Err(too_large(limits.max_body_bytes));
    }
    if !matches!(method, Method::Post | Method::Patch) {
        return Err(body_shape());
    }
    let text = std::str::from_utf8(bytes).map_err(|_| body_shape())?;
    let mut cur = Cur::new(text);
    cur.skip_ws();
    let body = match cur.peek() {
        Some('[') if method == Method::Post => {
            let rows = read_array(&mut cur)?;
            if rows.is_empty() {
                return Err(body_shape());
            }
            if rows.len() > limits.max_body_rows {
                return Err(body_shape());
            }
            same_keys(&rows)?;
            Body::Rows(rows)
        }
        Some('{') if method == Method::Post => Body::Rows(vec![read_object(&mut cur)?]),
        Some('{') if method == Method::Patch => Body::Set(read_object(&mut cur)?),
        _ => return Err(body_shape()),
    };
    cur.skip_ws();
    if !cur.eof() {
        return Err(body_shape());
    }
    Ok(body)
}

fn same_keys(rows: &[Row]) -> Result<(), TableError> {
    let Some(first) = rows.first() else {
        return Ok(());
    };
    let want: Vec<&str> = first.cells().iter().map(|(k, _)| k.as_str()).collect();
    for row in &rows[1..] {
        let got: Vec<&str> = row.cells().iter().map(|(k, _)| k.as_str()).collect();
        if got.len() != want.len() {
            return Err(body_shape());
        }
        let mut left = want.clone();
        let mut right = got;
        left.sort_unstable();
        right.sort_unstable();
        if left != right {
            return Err(body_shape());
        }
    }
    Ok(())
}

fn read_array(cur: &mut Cur<'_>) -> Result<Vec<Row>, TableError> {
    cur.bump();
    cur.skip_ws();
    let mut rows = Vec::new();
    if cur.peek() == Some(']') {
        cur.bump();
        return Ok(rows);
    }
    loop {
        cur.skip_ws();
        if cur.peek() != Some('{') {
            return Err(body_shape());
        }
        rows.push(read_object(cur)?);
        cur.skip_ws();
        match cur.peek() {
            Some(',') => {
                cur.bump();
            }
            Some(']') => {
                cur.bump();
                break;
            }
            _ => return Err(body_shape()),
        }
    }
    Ok(rows)
}

fn read_object(cur: &mut Cur<'_>) -> Result<Row, TableError> {
    cur.bump();
    cur.skip_ws();
    let mut cells = Vec::new();
    if cur.peek() == Some('}') {
        cur.bump();
        return Ok(Row::new(cells));
    }
    loop {
        cur.skip_ws();
        let key = read_string(cur)?;
        cur.skip_ws();
        if !cur.eat(":") {
            return Err(body_shape());
        }
        cur.skip_ws();
        let value = read_scalar(cur)?;
        let has_nul = key.contains('\0') || matches!(&value, Scalar::Text(t) if t.contains('\0'));
        if has_nul {
            return Err(TableError::InvalidRecord {
                row: None,
                reason: RecordFault::NulText { column: key },
            });
        }
        cells.push((key, value));
        cur.skip_ws();
        match cur.peek() {
            Some(',') => {
                cur.bump();
            }
            Some('}') => {
                cur.bump();
                break;
            }
            _ => return Err(body_shape()),
        }
    }
    Ok(Row::new(cells))
}

fn read_scalar(cur: &mut Cur<'_>) -> Result<Scalar, TableError> {
    match cur.peek() {
        Some('n') => {
            if !cur.eat("null") {
                return Err(body_shape());
            }
            Ok(Scalar::Null)
        }
        Some('t') => {
            if !cur.eat("true") {
                return Err(body_shape());
            }
            Ok(Scalar::Bool(true))
        }
        Some('f') => {
            if !cur.eat("false") {
                return Err(body_shape());
            }
            Ok(Scalar::Bool(false))
        }
        Some('"') => Ok(Scalar::Text(read_string(cur)?)),
        Some('-') | Some('0'..='9') => Ok(Scalar::Number(read_number(cur)?)),
        _ => Err(body_shape()),
    }
}

fn read_number(cur: &mut Cur<'_>) -> Result<String, TableError> {
    let start = cur.i;
    if cur.peek() == Some('-') {
        cur.bump();
    }
    match cur.peek() {
        Some('0') => {
            cur.bump();
        }
        Some('1'..='9') => {
            while matches!(cur.peek(), Some('0'..='9')) {
                cur.bump();
            }
        }
        _ => return Err(body_shape()),
    }
    if cur.peek() == Some('.') {
        cur.bump();
        if !matches!(cur.peek(), Some('0'..='9')) {
            return Err(body_shape());
        }
        while matches!(cur.peek(), Some('0'..='9')) {
            cur.bump();
        }
    }
    if matches!(cur.peek(), Some('e' | 'E')) {
        cur.bump();
        if matches!(cur.peek(), Some('+' | '-')) {
            cur.bump();
        }
        if !matches!(cur.peek(), Some('0'..='9')) {
            return Err(body_shape());
        }
        while matches!(cur.peek(), Some('0'..='9')) {
            cur.bump();
        }
    }
    Ok(cur.s[start..cur.i].to_owned())
}

fn read_string(cur: &mut Cur<'_>) -> Result<String, TableError> {
    if !cur.eat("\"") {
        return Err(body_shape());
    }
    let mut out = String::new();
    loop {
        match cur.bump() {
            None => return Err(body_shape()),
            Some('"') => return Ok(out),
            Some('\\') => match cur.bump() {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('/') => out.push('/'),
                Some('b') => out.push('\u{0008}'),
                Some('f') => out.push('\u{000c}'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('u') => out.push(read_hex_char(cur)?),
                _ => return Err(body_shape()),
            },
            Some(ch) if ch.is_control() => return Err(body_shape()),
            Some(ch) => out.push(ch),
        }
    }
}

fn read_hex_unit(cur: &mut Cur<'_>) -> Result<u32, TableError> {
    let mut bits = 0u32;
    for _ in 0..4 {
        let ch = cur.bump().ok_or_else(body_shape)?;
        let digit = ch.to_digit(16).ok_or_else(body_shape)?;
        bits = (bits << 4) | digit;
    }
    Ok(bits)
}

/// One `\u` escape; a high surrogate must be followed by a `\u` low surrogate (RFC 8259 § 7).
fn read_hex_char(cur: &mut Cur<'_>) -> Result<char, TableError> {
    let bits = read_hex_unit(cur)?;
    let Some(high) = bits.checked_sub(0xD800).filter(|h| *h < 0x400) else {
        // A lone low surrogate has no char and is refused here.
        return char::from_u32(bits).ok_or_else(body_shape);
    };
    if !cur.eat("\\u") {
        return Err(body_shape());
    }
    let low = read_hex_unit(cur)?
        .checked_sub(0xDC00)
        .filter(|l| *l < 0x400)
        .ok_or_else(body_shape)?;
    char::from_u32(0x10000 + (high << 10) + low).ok_or_else(body_shape)
}

struct Cur<'a> {
    s: &'a str,
    i: usize,
}

impl<'a> Cur<'a> {
    fn new(s: &'a str) -> Self {
        Self { s, i: 0 }
    }

    fn rest(&self) -> &'a str {
        &self.s[self.i..]
    }

    fn eof(&self) -> bool {
        self.i >= self.s.len()
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(' ' | '\t' | '\n' | '\r')) {
            self.bump();
        }
    }

    fn eat(&mut self, lit: &str) -> bool {
        if self.rest().starts_with(lit) {
            self.i += lit.len();
            true
        } else {
            false
        }
    }

    fn bump(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.i += ch.len_utf8();
        Some(ch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> BodyLimits {
        BodyLimits::default()
    }

    fn title_of(body: &[u8]) -> Result<Scalar, TableError> {
        match parse_body(body, Method::Post, &limits()).map_err(|r| r.error)? {
            Body::Rows(rows) => Ok(rows[0].cells()[1].1.clone()),
            Body::Set(_) => panic!("rows"),
        }
    }

    #[test]
    fn f10_surrogate_pair_escape_is_one_char_lone_surrogate_is_refused() {
        assert_eq!(
            title_of(b"{\"id\":1,\"title\":\"\x5cud83d\x5cude00\"}").unwrap(),
            Scalar::Text("\u{1F600}".into())
        );
        for bad in [
            r#"{"id":1,"title":"\ud83d"}"#,
            r#"{"id":1,"title":"\ud83dx"}"#,
            r#"{"id":1,"title":"\ude00"}"#,
            "{\"id\":1,\"title\":\"\x5cud83d\x5cu0041\"}",
        ] {
            assert!(
                matches!(
                    title_of(bad.as_bytes()),
                    Err(TableError::InvalidRecord {
                        reason: RecordFault::BodyShape,
                        ..
                    })
                ),
                "{bad}"
            );
        }
    }

    #[test]
    fn f11_nul_is_invalid_record_naming_the_column() {
        let err = title_of(br#"{"id":1,"title":"a\u0000b"}"#).unwrap_err();
        assert_eq!(
            err,
            TableError::InvalidRecord {
                row: None,
                reason: RecordFault::NulText {
                    column: "title".into()
                }
            }
        );
        assert_eq!(crate::rest::error::status_of(&err), 400);
        assert_eq!(err.retry(), stair_table::RetryClass::No);
    }

    #[test]
    fn f14_oversized_body_is_413_naming_the_limit() {
        let over = BodyLimits {
            max_body_rows: 1,
            max_body_bytes: 8,
        };
        let err = parse_body(br#"{"id":1,"title":"x"}"#, Method::Post, &over)
            .err()
            .unwrap()
            .error;
        assert_eq!(err, too_large(8));
        assert_eq!(crate::rest::error::status_of(&err), 413);
    }

    #[test]
    fn post_object_array_and_faults() {
        let Body::Rows(rows) =
            parse_body(br#"{"id":1,"name":"a"}"#, Method::Post, &limits()).unwrap()
        else {
            panic!("rows");
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].cells()[0],
            ("id".into(), Scalar::Number("1".into()))
        );

        let Body::Rows(many) = parse_body(
            br#"[{"id":1,"name":"a"},{"name":"b","id":2}]"#,
            Method::Post,
            &limits(),
        )
        .unwrap() else {
            panic!("rows");
        };
        assert_eq!(many.len(), 2);

        let Body::Set(set) = parse_body(br#"{"qty":0}"#, Method::Patch, &limits()).unwrap() else {
            panic!("set");
        };
        assert_eq!(set.cells().len(), 1);

        assert!(parse_body(b"[]", Method::Post, &limits()).is_err());
        assert!(parse_body(br#"[{"id":1},{"name":"a"}]"#, Method::Post, &limits()).is_err());
        assert!(parse_body(br#"{"id":{"n":1}}"#, Method::Post, &limits()).is_err());
        assert!(parse_body(br#"[{}]"#, Method::Patch, &limits()).is_err());
        let over = BodyLimits {
            max_body_rows: 1,
            max_body_bytes: 1024,
        };
        assert!(parse_body(br#"[{"id":1},{"id":2}]"#, Method::Post, &over).is_err());
        assert!(parse_body(br#"{"x":"POISON"}"#, Method::Get, &limits()).is_err());
    }
}
