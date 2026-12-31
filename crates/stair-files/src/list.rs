// SPDX-License-Identifier: Apache-2.0
//! Listing: folders derived from paths, one page in one snapshot (D9; program § 4.5).
//!
//! A page is a loop of single-row probes on the partial index `files_live`. The prefix is only a
//! range bound and a byte comparison; it never reaches `LIKE`.

use stair_table::{OrgId, Principal, Privilege, TxnMode};

use crate::error::FileError;
use crate::model::{ListEntry, ListPage, ListRequest, Order};
use crate::path::{MAX_PATH_BYTES, validate_cursor, validate_prefix};
use crate::service::FileService;
use crate::sql;

const DEFAULT_LIMIT: u32 = 100;

/// Where the next probe starts: the SQL operator and the value it compares `path` against.
type Bound = Option<(&'static str, String)>;

/// `prefix + TOP`: above every valid path that starts with `prefix`. `C` collation compares
/// bytes, and UTF-8 byte order is code point order, so U+10FFFF repeated past the longest
/// possible suffix sorts above any remainder.
fn above(prefix: &str) -> String {
    let top = '\u{10FFFF}';
    let repeats = (MAX_PATH_BYTES.saturating_sub(prefix.len())) / 4 + 1;
    let mut bound = String::with_capacity(prefix.len() + repeats * 4);
    bound.push_str(prefix);
    bound.extend(std::iter::repeat_n(top, repeats));
    bound
}

fn first_bound(prefix: &str, cursor: Option<&str>, order: Order) -> Bound {
    match (cursor, order) {
        (Some(folder), Order::Asc) if folder.ends_with('/') => {
            Some((">=", format!("{}0", &folder[..folder.len() - 1])))
        }
        (Some(folder), Order::Desc) if folder.ends_with('/') => Some(("<", folder.to_owned())),
        (Some(file), Order::Asc) => Some((">", file.to_owned())),
        (Some(file), Order::Desc) => Some(("<", file.to_owned())),
        (None, _) if prefix.is_empty() => None,
        (None, Order::Asc) => Some((">=", prefix.to_owned())),
        (None, Order::Desc) => Some(("<", above(prefix))),
    }
}

/// The entry a probed path becomes, and the bound that skips past it.
fn step(prefix: &str, path: &str, order: Order) -> (Option<String>, (&'static str, String)) {
    let rest = &path[prefix.len()..];
    match rest.find('/') {
        Some(slash) => {
            let segment = &rest[..slash];
            let folder = format!("{prefix}{segment}/");
            let next = match order {
                // `0` is the byte after `/`.
                Order::Asc => (">=", format!("{prefix}{segment}0")),
                Order::Desc => ("<", folder.clone()),
            };
            (Some(folder), next)
        }
        None => {
            let next = match order {
                Order::Asc => (">", path.to_owned()),
                Order::Desc => ("<", path.to_owned()),
            };
            (None, next)
        }
    }
}

impl FileService {
    /// Read-only, in one `REPEATABLE READ` snapshot. `next_cursor` is the last path or folder
    /// returned, never an offset, and is present only when another entry follows.
    pub async fn list(
        &self,
        org: &OrgId,
        caller: &Principal,
        req: ListRequest,
    ) -> Result<ListPage, FileError> {
        validate_prefix(&req.prefix)?;
        if let Some(cursor) = &req.cursor {
            validate_cursor(cursor, &req.prefix)?;
        }
        let limit = match req.limit {
            None => DEFAULT_LIMIT.min(u32::try_from(self.bounds.max_rows).unwrap_or(u32::MAX)),
            Some(0) => return Err(FileError::InvalidRequest("limit")),
            Some(limit) if u64::from(limit) > self.bounds.max_rows => {
                return Err(FileError::InvalidRequest("limit"));
            }
            Some(limit) => limit,
        };
        let table = self.resolve(org).await?;
        let descending = req.order == Order::Desc;
        // Owned captures only: a borrowing closure makes the call future not provably `Send`.
        let ListRequest {
            prefix,
            cursor,
            order,
            ..
        } = req;
        self.orgs
            .in_transaction(
                &table,
                caller,
                Privilege::Read,
                &self.bounds,
                TxnMode::ReadOnly,
                async move |db| {
                    let mut bound = first_bound(&prefix, cursor.as_deref(), order);
                    let mut entries = Vec::new();
                    // One probe per entry, plus one to detect the end.
                    for _ in 0..=limit {
                        let probe = sql::list_probe(
                            bound.as_ref().map(|(op, value)| (*op, value.as_str())),
                            descending,
                        );
                        let rows = db.query_statement_rows(&probe).await?;
                        let found = rows.first().map(sql::parse_file).transpose()?;
                        let Some(found) = found.filter(|f| f.row.path.starts_with(&prefix)) else {
                            return Ok(ListPage {
                                entries,
                                next_cursor: None,
                            });
                        };
                        if entries.len() == limit as usize {
                            let last = entries.last().map(|entry| match entry {
                                ListEntry::File(row) => row.path.clone(),
                                ListEntry::Folder { path } => path.clone(),
                            });
                            return Ok(ListPage {
                                entries,
                                next_cursor: last,
                            });
                        }
                        let (folder, next) = step(&prefix, &found.row.path, order);
                        entries.push(match folder {
                            Some(path) => ListEntry::Folder { path },
                            None => ListEntry::File(found.row),
                        });
                        bound = Some(next);
                    }
                    unreachable!("the loop returns by its last probe")
                },
            )
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_bounds_follow_the_table() {
        assert_eq!(first_bound("", None, Order::Asc), None);
        assert_eq!(first_bound("", None, Order::Desc), None);
        assert_eq!(
            first_bound("a/", None, Order::Asc),
            Some((">=", "a/".to_owned()))
        );
        let (op, top) = first_bound("a/", None, Order::Desc).expect("bound");
        assert_eq!(op, "<");
        assert!(top.starts_with("a/\u{10FFFF}"));
        assert_eq!(
            first_bound("a/", Some("a/b"), Order::Asc),
            Some((">", "a/b".to_owned()))
        );
        assert_eq!(
            first_bound("a/", Some("a/b"), Order::Desc),
            Some(("<", "a/b".to_owned()))
        );
        assert_eq!(
            first_bound("", Some("a/"), Order::Asc),
            Some((">=", "a0".to_owned()))
        );
        assert_eq!(
            first_bound("", Some("a/"), Order::Desc),
            Some(("<", "a/".to_owned()))
        );
    }

    #[test]
    fn top_sorts_above_every_valid_suffix() {
        let top = above("a");
        assert!(
            top.len() > MAX_PATH_BYTES,
            "longer than any remaining suffix"
        );
        let longest_suffix = format!("a{}", "\u{10FFFF}".repeat((MAX_PATH_BYTES - 1) / 4));
        assert!(longest_suffix.as_bytes() < top.as_bytes());
    }

    #[test]
    fn a_nested_path_becomes_one_folder_and_jumps_past_it() {
        let (entry, next) = step("a/", "a/x/y", Order::Asc);
        assert_eq!(entry.as_deref(), Some("a/x/"));
        assert_eq!(next, (">=", "a/x0".to_owned()));
        let (entry, next) = step("a/", "a/x/y", Order::Desc);
        assert_eq!(entry.as_deref(), Some("a/x/"));
        assert_eq!(next, ("<", "a/x/".to_owned()));
        let (entry, next) = step("a/", "a/z", Order::Asc);
        assert_eq!(entry, None);
        assert_eq!(next, (">", "a/z".to_owned()));
        // A file equal to the prefix is a file with an empty remainder.
        let (entry, _) = step("a", "a", Order::Asc);
        assert_eq!(entry, None);
    }
}
