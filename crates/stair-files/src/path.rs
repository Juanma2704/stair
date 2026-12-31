// SPDX-License-Identifier: Apache-2.0
//! D9 path rules, prefix and cursor checks. All run before any I/O.

use crate::error::FileError;

/// The longest path. Listing derives its upper bound from it.
pub(crate) const MAX_PATH_BYTES: usize = 1024;

/// A path is 1 to 1024 UTF-8 bytes. It does not start or end with `/`, and contains no `//`, no
/// `.` or `..` segment and no NUL byte.
pub(crate) fn validate_path(path: &str) -> Result<(), FileError> {
    if path.is_empty() || path.len() > MAX_PATH_BYTES {
        return Err(FileError::InvalidPath("length"));
    }
    if path.contains('\0') {
        return Err(FileError::InvalidPath("nul"));
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err(FileError::InvalidPath("edge slash"));
    }
    if path.contains("//") {
        return Err(FileError::InvalidPath("empty segment"));
    }
    if path
        .split('/')
        .any(|segment| segment == "." || segment == "..")
    {
        return Err(FileError::InvalidPath("dot segment"));
    }
    Ok(())
}

/// A prefix or a cursor: at most 1024 bytes, no NUL, no leading `/`, no `//`. It may end with `/`
/// and may end mid-segment. It is never normalised.
fn validate_bound(text: &str, what: &'static str) -> Result<(), FileError> {
    if text.len() > MAX_PATH_BYTES
        || text.contains('\0')
        || text.starts_with('/')
        || text.contains("//")
    {
        return Err(FileError::InvalidRequest(what));
    }
    Ok(())
}

pub(crate) fn validate_prefix(prefix: &str) -> Result<(), FileError> {
    validate_bound(prefix, "prefix")
}

/// The cursor starts with the prefix, is longer than it, and passes the prefix checks.
pub(crate) fn validate_cursor(cursor: &str, prefix: &str) -> Result<(), FileError> {
    validate_bound(cursor, "cursor")?;
    if !cursor.starts_with(prefix) || cursor.len() <= prefix.len() {
        return Err(FileError::InvalidRequest("cursor"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_follow_d9() {
        for ok in ["a", "a/b", "reports/q3.pdf", "a.b/.c", "é/ü", "a..b"] {
            assert!(validate_path(ok).is_ok(), "{ok}");
        }
        for bad in ["", "/a", "a/", "a//b", "a/./b", "a/../b", ".", "..", "a\0b"] {
            assert!(validate_path(bad).is_err(), "{bad:?}");
        }
        assert!(validate_path(&"a".repeat(1024)).is_ok());
        assert!(validate_path(&"a".repeat(1025)).is_err());
        assert!(validate_path(&"é".repeat(513)).is_err(), "bytes, not chars");
    }

    #[test]
    fn prefix_and_cursor_checks() {
        assert!(validate_prefix("").is_ok());
        assert!(validate_prefix("a/b").is_ok());
        assert!(validate_prefix("a/").is_ok());
        assert!(validate_prefix("/a").is_err());
        assert!(validate_prefix("a//").is_err());
        assert!(validate_prefix("a\0").is_err());
        assert!(validate_cursor("a/b", "a/").is_ok());
        assert!(validate_cursor("a/b/", "a/").is_ok());
        assert!(validate_cursor("a/", "a/").is_err(), "not longer");
        assert!(validate_cursor("b/x", "a/").is_err(), "outside the prefix");
        assert!(validate_cursor("x", "").is_ok());
    }
}
