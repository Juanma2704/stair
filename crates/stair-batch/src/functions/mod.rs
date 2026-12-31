// SPDX-License-Identifier: Apache-2.0
//! Stair-owned SQL rewrites and the PIVOT two-step execute.

pub(crate) mod pivot;
pub(crate) mod state_duration;

/// One `NAME(...)` span. `end` is exclusive, after the closing `)`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CallSpan<'a> {
    pub start: usize,
    pub end: usize,
    pub args: &'a str,
}

pub(crate) fn find_calls<'a>(sql: &'a str, name: &str) -> Vec<CallSpan<'a>> {
    let bytes = sql.as_bytes();
    let needle = name.as_bytes();
    let mut i = 0;
    let mut out = Vec::new();
    while i < bytes.len() {
        if bytes[i] == b'\'' || bytes[i] == b'"' {
            i = skip_quoted(bytes, i);
            continue;
        }
        let prev_ok = i == 0 || !is_ident_byte(bytes[i - 1]);
        if prev_ok && starts_with_ci(&bytes[i..], needle) {
            let after_name = i + needle.len();
            if after_name < bytes.len() && is_ident_byte(bytes[after_name]) {
                i += 1;
                continue;
            }
            let mut j = after_name;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j < bytes.len()
                && bytes[j] == b'('
                && let Some(close) = matching_paren(sql, j)
            {
                out.push(CallSpan {
                    start: i,
                    end: close + 1,
                    args: sql[j + 1..close].trim(),
                });
                i = close + 1;
                continue;
            }
        }
        i += 1;
    }
    out
}

pub(crate) fn find_keyword(sql: &str, name: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let needle = name.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' || bytes[i] == b'"' {
            i = skip_quoted(bytes, i);
            continue;
        }
        let prev_ok = i == 0 || !is_ident_byte(bytes[i - 1]);
        if prev_ok && starts_with_ci(&bytes[i..], needle) {
            let after = i + needle.len();
            if after == bytes.len() || !is_ident_byte(bytes[after]) {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

pub(crate) fn matching_paren(sql: &str, open: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    if open >= bytes.len() || bytes[open] != b'(' {
        return None;
    }
    let mut depth = 0;
    let mut i = open;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' || b == b'"' {
            i = skip_quoted(bytes, i);
            continue;
        }
        match b {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

pub(crate) fn skip_ws(sql: &str, mut i: usize) -> usize {
    let bytes = sql.as_bytes();
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    i
}

pub(crate) fn take_ident(sql: &str, start: usize) -> Option<(&str, usize)> {
    let bytes = sql.as_bytes();
    if start >= bytes.len() || !is_ident_start(bytes[start]) {
        return None;
    }
    let mut i = start + 1;
    while i < bytes.len() && is_ident_byte(bytes[i]) {
        i += 1;
    }
    Some((&sql[start..i], i))
}

/// After a call's closing `)`, consume an optional `AS alias` and return the new exclusive end.
pub(crate) fn consume_as_alias(sql: &str, after_call: usize) -> (usize, Option<&str>) {
    let i = skip_ws(sql, after_call);
    if !starts_with_ci(&sql.as_bytes()[i..], b"AS") {
        return (after_call, None);
    }
    let after_as = i + 2;
    if after_as < sql.len() && is_ident_byte(sql.as_bytes()[after_as]) {
        return (after_call, None);
    }
    let j = skip_ws(sql, after_as);
    match take_ident(sql, j) {
        Some((alias, end)) => (end, Some(alias)),
        None => (after_call, None),
    }
}

fn skip_quoted(bytes: &[u8], start: usize) -> usize {
    let quote = bytes[start];
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == quote {
            if quote == b'\'' && i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    bytes.len()
}

fn starts_with_ci(hay: &[u8], needle: &[u8]) -> bool {
    hay.len() >= needle.len() && hay[..needle.len()].eq_ignore_ascii_case(needle)
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}
