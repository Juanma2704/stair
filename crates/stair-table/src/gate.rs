// SPDX-License-Identifier: Apache-2.0
//! What both gates share (P13.5 D6, P13.6 AM-8): the privilege a request asks, the refusal
//! mapping and the one decision line, so a refusal reads the same in the open and the kernel
//! build. The questions themselves sit behind [`crate::authz::Gate`].

use std::time::Duration;

use stair_bridge::WriteError;
use uuid::Uuid;

use crate::error::TableError;
use crate::model::{OrgId, Principal, Via};

/// What a request asks of a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Privilege {
    Read,
    Write,
}

impl Privilege {
    pub fn verb(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

const DECISION_TARGET: &str = "stair::authz";

/// The kernel paths hold no `Bounds`, so their `Unavailable` carries the `Bounds` default hint.
const KERNEL_RETRY_AFTER: Duration = Duration::from_secs(1);

pub fn kernel_unavailable() -> TableError {
    TableError::Unavailable {
        retry_after: KERNEL_RETRY_AFTER,
    }
}

/// A failed kernel statement (AZ-2): logged without its text, answered `Unavailable`.
pub fn kernel_failed(error: &WriteError) -> TableError {
    tracing::error!(
        sqlstate = error.sqlstate(),
        error = error.redacted_message(),
        "kernel statement"
    );
    kernel_unavailable()
}

/// A table's kernel object: its id as lowercase hyphenated UUID text.
pub fn table_object(id: [u8; 16]) -> String {
    Uuid::from_bytes(id).to_string()
}

/// Asked true is `Ok`; no read is `NotFound` (the table stays hidden, AZ-4); a refused write on
/// a workflow output is `ReadOnlyTable` (D13); anything else is `Unauthorized`.
pub fn refusal(
    read_only: bool,
    asked: Privilege,
    asked_true: bool,
    read_true: bool,
) -> Result<(), TableError> {
    if asked_true {
        return Ok(());
    }
    if !read_true {
        return Err(TableError::NotFound);
    }
    if asked == Privilege::Write && read_only {
        return Err(TableError::ReadOnlyTable);
    }
    Err(TableError::Unauthorized)
}

/// Call true is `Ok`; no read is `FunctionNotFound`, the same answer as an unknown function.
pub fn function_refusal(call_true: bool, read_true: bool) -> Result<(), TableError> {
    match (call_true, read_true) {
        (true, _) => Ok(()),
        (false, false) => Err(TableError::FunctionNotFound),
        (false, true) => Err(TableError::Unauthorized),
    }
}

/// The one line per gate decision (D7, V30): which implementation decided (`open` or `kernel`),
/// the caller, `via = "hosted_mcp"` for a request from the hosted MCP server, and the outcome.
pub fn log_decision(
    authz: &'static str,
    caller: &Principal,
    org: &OrgId,
    verb: &str,
    object: &str,
    outcome: &Result<(), TableError>,
) {
    let outcome = outcome.as_ref().map_or_else(TableError::code, |()| "allow");
    // Absent from the line unless the entry check admitted the hosted MCP server (D7).
    let via = (caller.via == Some(Via::HostedMcp)).then_some("hosted_mcp");
    tracing::info!(
        target: DECISION_TARGET,
        authz,
        principal = caller.principal.as_str(),
        via,
        org = org.as_str(),
        verb,
        object,
        outcome,
    );
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    #[derive(Clone, Default)]
    struct LogBuf(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuf {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log buffer").extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn gate_refusal_maps_the_two_answers() {
        use Privilege::{Read, Write};
        let cases = [
            (false, Read, true, true, Ok(())),
            (false, Write, true, true, Ok(())),
            (false, Read, false, false, Err(TableError::NotFound)),
            (false, Write, false, false, Err(TableError::NotFound)),
            (false, Read, false, true, Err(TableError::Unauthorized)),
            (false, Write, false, true, Err(TableError::Unauthorized)),
            (true, Write, false, true, Err(TableError::ReadOnlyTable)),
            (true, Write, false, false, Err(TableError::NotFound)),
            (true, Read, false, true, Err(TableError::Unauthorized)),
        ];
        for (read_only, asked, asked_true, read_true, want) in cases {
            assert_eq!(
                refusal(read_only, asked, asked_true, read_true),
                want,
                "read_only={read_only} asked={asked:?} asked_true={asked_true} read_true={read_true}"
            );
        }
    }

    #[test]
    fn gate_function_refusal_hides_a_function_the_caller_cannot_read() {
        assert_eq!(function_refusal(true, true), Ok(()));
        assert_eq!(function_refusal(true, false), Ok(()));
        assert_eq!(
            function_refusal(false, false),
            Err(TableError::FunctionNotFound)
        );
        assert_eq!(function_refusal(false, true), Err(TableError::Unauthorized));
    }

    #[test]
    fn gate_table_object_is_the_lowercase_hyphenated_uuid() {
        let id = [
            0xAB, 0xCD, 0xEF, 0x01, 0x23, 0x45, 0x67, 0x89, 0xAB, 0xCD, 0xEF, 0x01, 0x23, 0x45,
            0x67, 0x89,
        ];
        assert_eq!(table_object(id), "abcdef01-2345-6789-abcd-ef0123456789");
    }

    /// V82: one line per decision; `via` only for the hosted MCP server after its entry check.
    #[test]
    fn gate_decision_line_names_the_hosted_mcp_server() {
        let person = Principal::user("ana", false).expect("an id");
        let unchecked = Principal::delegated("ana", false).expect("a person");
        let hosted = unchecked.clone().hosted();
        let org = OrgId::new("acme");
        for (caller, via) in [
            (&person, None),
            (&unchecked, None),
            (&hosted, Some("hosted_mcp")),
        ] {
            let buf = LogBuf::default();
            let writer = buf.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::INFO)
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            tracing::subscriber::with_default(subscriber, || {
                log_decision("kernel", caller, &org, "read", "an-object", &Ok(()));
            });
            let text = String::from_utf8(buf.0.lock().expect("log buffer").clone()).expect("utf8");
            assert_eq!(text.lines().count(), 1, "{text}");
            assert!(text.contains(DECISION_TARGET), "{text}");
            assert!(text.contains("authz=\"kernel\""), "{text}");
            assert!(
                text.contains(&format!("principal=\"{}\"", caller.principal)),
                "{text}"
            );
            match via {
                Some(via) => assert!(text.contains(&format!("via=\"{via}\"")), "{text}"),
                None => assert!(!text.contains(" via="), "{text}"),
            }
        }
    }

    #[test]
    fn gate_decision_is_one_line_with_the_five_fields() {
        let buf = LogBuf::default();
        let writer = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let org = OrgId::new("acme");
        let caller = Principal::user("ada", false).expect("an id");
        tracing::subscriber::with_default(subscriber, || {
            log_decision(
                "open",
                &caller,
                &org,
                "write",
                "an-object",
                &Err(TableError::Unauthorized),
            );
        });
        let text = String::from_utf8(buf.0.lock().expect("log buffer").clone()).expect("utf8");
        assert_eq!(text.lines().count(), 1, "{text}");
        for field in [
            "stair::authz",
            "authz=\"open\"",
            "principal=\"user:ada\"",
            "org=\"acme\"",
            "verb=\"write\"",
            "object=\"an-object\"",
            "outcome=\"unauthorized\"",
        ] {
            assert!(text.contains(field), "{field} missing from {text}");
        }
    }
}
