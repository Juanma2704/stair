// SPDX-License-Identifier: Apache-2.0
//! The typed entry (D3). It holds no message and no free text: the crate builds the message
//! from these values (EL-L1, PD5).

use std::time::Duration;

use crate::trace::TraceContext;

/// Longest [`Name`] and [`RunId`], in bytes.
const MAX_ID_BYTES: usize = 128;

/// What ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryKind {
    Function,
    View,
    Source,
    Webhook,
    Sink,
    /// A permission check or a lookup refused the caller (A1-D2).
    Refused,
    /// A traced request read a table (P21.3 D7).
    Read,
    /// A traced request wrote a table (P21.3 D7).
    Write,
}

impl EntryKind {
    /// The stored text.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Function => "function",
            Self::View => "view",
            Self::Source => "source",
            Self::Webhook => "webhook",
            Self::Sink => "sink",
            Self::Refused => "refused",
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

/// How an execution ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    Failed(ErrorCode),
}

/// The fixed set of error codes (EL-L1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    /// Arguments or data were refused.
    InvalidInput,
    /// A table constraint refused a write.
    Constraint,
    /// A transaction or idempotency conflict.
    Conflict,
    /// A time limit ran out.
    Timeout,
    /// A needed right is missing.
    Permission,
    /// A connection's credential failed or is missing.
    Auth,
    /// A function, workflow or config does not match the data.
    InvalidDefinition,
    /// Reading a source or an input failed.
    SourceFailed,
    /// Writing a destination failed.
    WriteFailed,
    /// A remote service refused a delivery for good.
    Refused,
    /// A database, Lake or service was not reachable.
    Unavailable,
    /// The result is not known.
    OutcomeUnknown,
    /// Anything else.
    Internal,
}

impl ErrorCode {
    const ALL: [Self; 13] = [
        Self::InvalidInput,
        Self::Constraint,
        Self::Conflict,
        Self::Timeout,
        Self::Permission,
        Self::Auth,
        Self::InvalidDefinition,
        Self::SourceFailed,
        Self::WriteFailed,
        Self::Refused,
        Self::Unavailable,
        Self::OutcomeUnknown,
        Self::Internal,
    ];

    /// The stored text.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidInput => "invalid_input",
            Self::Constraint => "constraint",
            Self::Conflict => "conflict",
            Self::Timeout => "timeout",
            Self::Permission => "permission",
            Self::Auth => "auth",
            Self::InvalidDefinition => "invalid_definition",
            Self::SourceFailed => "source_failed",
            Self::WriteFailed => "write_failed",
            Self::Refused => "refused",
            Self::Unavailable => "unavailable",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::Internal => "internal",
        }
    }

    /// The code whose stored text is `text`; `None` for any other text.
    pub fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|code| code.as_str() == text)
    }

    /// The only SQLSTATE mapping.
    pub fn from_sqlstate(sqlstate: &str) -> Self {
        match sqlstate {
            "40001" | "40P01" => Self::Conflict,
            "57014" => Self::Timeout,
            "42501" => Self::Permission,
            "25006" => Self::InvalidDefinition,
            _ if sqlstate.starts_with("22") => Self::InvalidInput,
            _ if sqlstate.starts_with("23") => Self::Constraint,
            _ if sqlstate.starts_with("28") => Self::Auth,
            _ if sqlstate.starts_with("42") => Self::InvalidDefinition,
            _ if ["08", "53", "57P0"]
                .iter()
                .any(|class| sqlstate.starts_with(class)) =>
            {
                Self::Unavailable
            }
            _ => Self::Internal,
        }
    }
}

/// A function, view, table, step or sink name: 1 to 128 bytes, no control characters.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Name(String);

impl Name {
    pub fn new(name: &str) -> Option<Self> {
        let fits = (1..=MAX_ID_BYTES).contains(&name.len());
        (fits && !name.chars().any(char::is_control)).then(|| Self(name.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The id that links related entries: 1 to 128 of `[A-Za-z0-9_.:-]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunId(String);

impl RunId {
    pub fn new(id: &str) -> Option<Self> {
        let fits = (1..=MAX_ID_BYTES).contains(&id.len());
        let plain = id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.:-".contains(&byte));
        (fits && plain).then(|| Self(id.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Where the request behind an entry came from (A1-D1). Empty for a producer with no
/// request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Origin {
    pub trace: Option<TraceContext>,
    /// The owner of the caller's API key; `None` for a person and for a project key.
    pub key_owner: Option<String>,
}

/// One execution, as a producer reports it. [`crate::RunLog::record`] adds the id and time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub kind: EntryKind,
    pub name: Name,
    /// Table, step or sink target; used in the message.
    pub step: Option<Name>,
    pub outcome: Outcome,
    pub duration: Duration,
    pub rows: Option<u64>,
    pub run_id: Option<RunId>,
    /// The authenticated principal, when a caller exists.
    pub caller: Option<String>,
    pub origin: Origin,
}

impl Entry {
    /// The stored message, built only from typed values (PD5).
    pub(crate) fn message(&self) -> Option<String> {
        // Missing and forbidden read the same.
        if self.kind == EntryKind::Refused {
            return Some("not found or not allowed".to_owned());
        }
        let step = self.step.as_ref().map(Name::as_str);
        match self.outcome {
            Outcome::Failed(code) => {
                let at = step.map(|step| format!(" at {step}")).unwrap_or_default();
                Some(format!(
                    "{} {} failed: {}{at}",
                    self.kind.as_str(),
                    self.name.as_str(),
                    code.as_str()
                ))
            }
            Outcome::Ok => {
                let said = match self.kind {
                    EntryKind::Sink => "wrote to",
                    EntryKind::Read | EntryKind::Write => "named in",
                    _ => return None,
                };
                step.map(|step| format!("{said} {step}"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(kind: EntryKind, step: Option<&str>, outcome: Outcome) -> Entry {
        Entry {
            kind,
            name: Name::new("place_order").expect("name"),
            step: step.and_then(Name::new),
            outcome,
            duration: Duration::from_millis(40),
            rows: None,
            run_id: None,
            caller: None,
            origin: Origin::default(),
        }
    }

    #[test]
    fn runlog_message_is_built_from_typed_values() {
        let failed = Outcome::Failed(ErrorCode::Constraint);
        let cases = [
            (
                entry(EntryKind::Function, None, failed),
                Some("function place_order failed: constraint"),
            ),
            (
                entry(EntryKind::Source, Some("orders"), failed),
                Some("source place_order failed: constraint at orders"),
            ),
            (
                entry(EntryKind::Sink, Some("orders"), Outcome::Ok),
                Some("wrote to orders"),
            ),
            (entry(EntryKind::Source, Some("orders"), Outcome::Ok), None),
            (entry(EntryKind::Function, None, Outcome::Ok), None),
        ];
        for (entry, message) in cases {
            assert_eq!(entry.message().as_deref(), message, "{entry:?}");
        }
    }

    #[test]
    fn view_entry_is_stored_and_named_as_a_view() {
        assert_eq!(EntryKind::View.as_str(), "view");
        let failed = entry(
            EntryKind::View,
            None,
            Outcome::Failed(ErrorCode::Unavailable),
        );
        assert_eq!(
            failed.message().as_deref(),
            Some("view place_order failed: unavailable")
        );
        assert_eq!(entry(EntryKind::View, None, Outcome::Ok).message(), None);
    }

    #[test]
    fn traced_entry_message_says_where_a_table_was_named() {
        let failed = Outcome::Failed(ErrorCode::Unavailable);
        for kind in [EntryKind::Read, EntryKind::Write] {
            let text = kind.as_str();
            let step = Some("a statement");
            assert_eq!(
                entry(kind, step, Outcome::Ok).message().as_deref(),
                Some("named in a statement")
            );
            assert_eq!(entry(kind, None, Outcome::Ok).message(), None);
            assert_eq!(
                entry(kind, step, failed).message(),
                Some(format!(
                    "{text} place_order failed: unavailable at a statement"
                ))
            );
        }
    }

    #[test]
    fn runlog_trace_a_refusal_reads_the_same_whatever_refused_it() {
        for code in [ErrorCode::Permission, ErrorCode::InvalidInput] {
            let refused = entry(EntryKind::Refused, None, Outcome::Failed(code));
            assert_eq!(
                refused.message().as_deref(),
                Some("not found or not allowed")
            );
        }
        let ran = entry(
            EntryKind::Function,
            None,
            Outcome::Failed(ErrorCode::Permission),
        );
        assert_eq!(
            ran.message().as_deref(),
            Some("function place_order failed: permission")
        );
    }

    #[test]
    fn runlog_parse_accepts_only_the_listed_codes() {
        let listed = [
            "invalid_input",
            "constraint",
            "conflict",
            "timeout",
            "permission",
            "auth",
            "invalid_definition",
            "source_failed",
            "write_failed",
            "refused",
            "unavailable",
            "outcome_unknown",
            "internal",
        ];
        for text in listed {
            assert_eq!(ErrorCode::parse(text).map(ErrorCode::as_str), Some(text));
        }
        for other in ["", "Internal", "internal ", "duplicate key value"] {
            assert_eq!(ErrorCode::parse(other), None, "{other:?}");
        }
    }

    #[test]
    fn runlog_every_sqlstate_class_has_one_code() {
        use ErrorCode::*;
        let cases = [
            ("22P02", InvalidInput),
            ("23505", Constraint),
            ("40001", Conflict),
            ("40P01", Conflict),
            ("40002", Internal),
            ("57014", Timeout),
            ("42501", Permission),
            ("28P01", Auth),
            ("42703", InvalidDefinition),
            ("25006", InvalidDefinition),
            ("25001", Internal),
            ("08006", Unavailable),
            ("53300", Unavailable),
            ("57P01", Unavailable),
            ("XX000", Internal),
            ("", Internal),
        ];
        for (sqlstate, code) in cases {
            assert_eq!(ErrorCode::from_sqlstate(sqlstate), code, "{sqlstate}");
        }
    }

    #[test]
    fn runlog_name_and_run_id_hold_1_to_128_bytes() {
        for (len, accepted) in [(0, false), (1, true), (128, true), (129, false)] {
            let text = "a".repeat(len);
            assert_eq!(Name::new(&text).is_some(), accepted, "name of {len}");
            assert_eq!(RunId::new(&text).is_some(), accepted, "run id of {len}");
        }
        assert!(Name::new("Órdenes 2026").is_some());
        assert!(Name::new("a\nb").is_none());
        // 65 two-byte characters are 130 bytes.
        assert!(Name::new(&"é".repeat(65)).is_none());
        assert!(RunId::new("run_1.2:x-Y").is_some());
        for refused in ["a b", "a/b", "é", "a'b"] {
            assert!(RunId::new(refused).is_none(), "{refused:?}");
        }
    }
}
