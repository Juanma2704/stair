// SPDX-License-Identifier: Apache-2.0
//! Argument grammar and decrypt/list-keys loop for `stair-decrypt` (P6.2 D8).

use std::collections::HashSet;
use std::io::{BufRead, Write};

use stair_bridge::SecretSource;
use stair_stream::{EnvelopeRef, FieldReader};

/// Every non-blank input was processed, including zero inputs.
pub const EXIT_OK: i32 = 0;
/// An input failed. Nothing further was written to stdout.
pub const EXIT_INPUT: i32 = 1;
/// Usage error. Nothing was read and nothing was written to stdout.
pub const EXIT_USAGE: i32 = 2;

const USAGE: &str = "\
stair-decrypt --org <ORG> --event <EVENT_ID> [ENVELOPE]
stair-decrypt --list-keys
stair-decrypt --help

Decrypt cosmos-enc:1:… envelopes using the caller's secret plane
(STAIR_SECRETS_DIR, default /run/secrets). Keys are resolved by the
name in each envelope. There is no --key-name override and no key
material on the command line.

With ENVELOPE, decrypt that one string. Without it, read stdin: one
envelope per non-blank line, one compact JSON value per stdout line.
Blank lines (ASCII whitespace only) are skipped: no output, not a
failure. Empty input succeeds.

--list-keys reads stdin and prints each distinct key name in first-seen
order. It resolves nothing and decrypts nothing. It cannot be combined
with ENVELOPE, --org, or --event.

--org and --event are required to decrypt. They are passed through
verbatim; the reader lowercases them.

Exit 0: every non-blank input was processed.
Exit 1: an input failed; the first failure ends the run.
Exit 2: usage error.

Rejected: --continue-on-error, --out, --json-lines-errors, --key-name.
";

enum Mode {
    Help,
    ListKeys,
    Decrypt {
        org: String,
        event: String,
        envelope: Option<String>,
    },
}

/// Parse `argv` (including argv0) and run. `source` is the caller's secret plane.
pub fn run(
    args: &[String],
    stdin: impl BufRead,
    stdout: impl Write,
    mut stderr: impl Write,
    source: SecretSource,
) -> i32 {
    let mode = match parse_args(args) {
        Ok(mode) => mode,
        Err(msg) => {
            let _ = writeln!(stderr, "{msg}");
            let _ = write!(stderr, "{USAGE}");
            return EXIT_USAGE;
        }
    };
    match mode {
        Mode::Help => {
            let mut stdout = stdout;
            let _ = write!(stdout, "{USAGE}");
            EXIT_OK
        }
        Mode::ListKeys => list_keys(stdin, stdout, stderr),
        Mode::Decrypt {
            org,
            event,
            envelope,
        } => decrypt(stdin, stdout, stderr, source, &org, &event, envelope),
    }
}

fn parse_args(args: &[String]) -> Result<Mode, String> {
    let mut help = false;
    let mut list_keys = false;
    let mut org: Option<String> = None;
    let mut event: Option<String> = None;
    let mut envelope: Option<String> = None;

    let mut i = 1;
    while i < args.len() {
        let a = &args[i];
        match a.as_str() {
            "--help" => help = true,
            "--list-keys" => {
                if list_keys {
                    return Err("usage: --list-keys given twice".to_owned());
                }
                list_keys = true;
            }
            "--org" => {
                if org.is_some() {
                    return Err("usage: --org given twice".to_owned());
                }
                i += 1;
                let Some(v) = args.get(i) else {
                    return Err("usage: --org requires a value".to_owned());
                };
                org = Some(v.clone());
            }
            "--event" => {
                if event.is_some() {
                    return Err("usage: --event given twice".to_owned());
                }
                i += 1;
                let Some(v) = args.get(i) else {
                    return Err("usage: --event requires a value".to_owned());
                };
                event = Some(v.clone());
            }
            "--continue-on-error" | "--out" | "--json-lines-errors" | "--key-name" => {
                return Err(format!("usage: unknown flag {a}"));
            }
            flag if flag.starts_with('-') => {
                return Err(format!("usage: unknown flag {flag}"));
            }
            positional => {
                if envelope.is_some() {
                    return Err("usage: positional ENVELOPE given twice".to_owned());
                }
                envelope = Some(positional.to_owned());
            }
        }
        i += 1;
    }

    if help {
        return Ok(Mode::Help);
    }
    if list_keys {
        if org.is_some() || event.is_some() || envelope.is_some() {
            return Err(
                "usage: --list-keys cannot be combined with ENVELOPE, --org, or --event".to_owned(),
            );
        }
        return Ok(Mode::ListKeys);
    }
    let Some(org) = org else {
        return Err("usage: --org is required".to_owned());
    };
    let Some(event) = event else {
        return Err("usage: --event is required".to_owned());
    };
    Ok(Mode::Decrypt {
        org,
        event,
        envelope,
    })
}

fn list_keys(stdin: impl BufRead, mut stdout: impl Write, mut stderr: impl Write) -> i32 {
    let mut seen = HashSet::new();
    for line in stdin.lines() {
        let line = match line {
            Ok(line) => line,
            Err(err) => {
                let _ = writeln!(stderr, "{err}");
                return EXIT_INPUT;
            }
        };
        if line.trim_ascii().is_empty() {
            continue;
        }
        match EnvelopeRef::parse(&line) {
            Ok(parsed) => {
                let name = parsed.key_name().as_str();
                if seen.insert(name.to_owned()) && writeln!(stdout, "{name}").is_err() {
                    return EXIT_INPUT;
                }
            }
            Err(err) => {
                let _ = writeln!(stderr, "{err}");
                return EXIT_INPUT;
            }
        }
    }
    EXIT_OK
}

fn decrypt(
    stdin: impl BufRead,
    mut stdout: impl Write,
    mut stderr: impl Write,
    source: SecretSource,
    org: &str,
    event: &str,
    envelope: Option<String>,
) -> i32 {
    let mut reader = FieldReader::new(source);
    if let Some(envelope) = envelope {
        return open_one(&mut reader, &envelope, org, event, &mut stdout, &mut stderr);
    }
    for line in stdin.lines() {
        let line = match line {
            Ok(line) => line,
            Err(err) => {
                let _ = writeln!(stderr, "{err}");
                return EXIT_INPUT;
            }
        };
        if line.trim_ascii().is_empty() {
            continue;
        }
        let code = open_one(&mut reader, &line, org, event, &mut stdout, &mut stderr);
        if code != EXIT_OK {
            return code;
        }
    }
    EXIT_OK
}

fn open_one(
    reader: &mut FieldReader,
    envelope: &str,
    org: &str,
    event: &str,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> i32 {
    match reader.open_field(envelope, org, event) {
        Ok(value) => match serde_json::to_string(&value) {
            Ok(json) => {
                if writeln!(stdout, "{json}").is_err() {
                    return EXIT_INPUT;
                }
                EXIT_OK
            }
            Err(err) => {
                let _ = writeln!(stderr, "{err}");
                EXIT_INPUT
            }
        },
        Err(err) => {
            let _ = writeln!(stderr, "{err}");
            EXIT_INPUT
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use stair_bridge::{Secret, SecretKey, SecretSource};
    use stair_stream::{Aad, FieldCipher};
    use std::io::Cursor;
    use std::path::PathBuf;

    const KEY_B64: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";
    const KEY_NAME: &str = "acme.field-key-1";

    fn argv(rest: &[&str]) -> Vec<String> {
        let mut v = vec!["stair-decrypt".to_owned()];
        v.extend(rest.iter().map(|s| (*s).to_owned()));
        v
    }

    fn invoke(args: &[&str], stdin: &str, source: SecretSource) -> (i32, String, String) {
        let args = argv(args);
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let code = run(
            &args,
            Cursor::new(stdin.as_bytes()),
            &mut stdout,
            &mut stderr,
            source,
        );
        (
            code,
            String::from_utf8(stdout).unwrap(),
            String::from_utf8(stderr).unwrap(),
        )
    }

    fn empty_source() -> SecretSource {
        SecretSource::with_root(PathBuf::from("/tmp/stair-decrypt-no-such-plane"))
    }

    fn plane_with_key() -> (SecretSource, PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "stair-decrypt-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(KEY_NAME), KEY_B64).unwrap();
        (SecretSource::with_root(&dir), dir)
    }

    fn envelope_for(value: serde_json::Value, org: &str, event: &str) -> String {
        let key = SecretKey::from_secret(Secret::new(KEY_B64.to_owned())).unwrap();
        let mut cipher = FieldCipher::new(key, KEY_NAME.to_owned(), 100);
        cipher.encrypt_field(&value, Aad::new(org, event)).unwrap()
    }

    /// CLI grammar (D8): each usage-error row exits 2.
    #[test]
    fn cli_grammar_usage_errors_exit_2() {
        let cases: &[&[&str]] = &[
            &[],
            &["--org", "acme"],
            &["--event", "patient_bp"],
            &["--list-keys", "--org", "acme"],
            &["--list-keys", "--event", "patient_bp"],
            &["--list-keys", "cosmos-enc:1:k:aaaa"],
            &["--unknown"],
            &["--org", "a", "--event", "b", "one", "two"],
            &["--continue-on-error", "--org", "a", "--event", "b"],
            &["--out", "x"],
            &["--json-lines-errors"],
            &["--key-name", "x"],
        ];
        for args in cases {
            let (code, stdout, stderr) = invoke(args, "", empty_source());
            assert_eq!(code, EXIT_USAGE, "args={args:?}");
            assert!(stdout.is_empty(), "stdout must be empty on usage: {args:?}");
            assert!(stderr.contains("usage:"), "stderr={stderr}");
        }
    }

    #[test]
    fn cli_grammar_list_keys_with_org_is_usage() {
        let (code, stdout, _) = invoke(&["--list-keys", "--org", "acme"], "", empty_source());
        assert_eq!(code, EXIT_USAGE);
        assert!(stdout.is_empty());
    }

    #[test]
    fn cli_grammar_decrypt_without_event_is_usage() {
        let (code, stdout, _) = invoke(&["--org", "acme"], "", empty_source());
        assert_eq!(code, EXIT_USAGE);
        assert!(stdout.is_empty());
    }

    #[test]
    fn cli_help_exits_0() {
        let (code, stdout, stderr) = invoke(&["--help"], "", empty_source());
        assert_eq!(code, EXIT_OK);
        assert!(stdout.contains("stair-decrypt --org"));
        assert!(stderr.is_empty());
    }

    /// CLI exit codes: empty input 0; --list-keys 0; failed input 1.
    #[test]
    fn cli_exit_codes() {
        let (code, stdout, stderr) = invoke(
            &["--org", "acme", "--event", "patient_bp"],
            "",
            empty_source(),
        );
        assert_eq!(code, EXIT_OK);
        assert!(stdout.is_empty());
        assert!(stderr.is_empty());

        let env = envelope_for(json!(1), "acme", "patient_bp");
        let (code, stdout, stderr) = invoke(&["--list-keys"], &format!("{env}\n"), empty_source());
        assert_eq!(code, EXIT_OK);
        assert_eq!(stdout, format!("{KEY_NAME}\n"));
        assert!(stderr.is_empty());

        let (code, stdout, stderr) = invoke(
            &["--org", "acme", "--event", "patient_bp"],
            "not-an-envelope\n",
            empty_source(),
        );
        assert_eq!(code, EXIT_INPUT);
        assert!(stdout.is_empty());
        assert!(!stderr.is_empty());
    }

    /// Blank lines (D7): trailing newline and interior blanks are skipped.
    #[test]
    fn blank_lines_skipped_order_preserved() {
        let (source, dir) = plane_with_key();
        let a = envelope_for(json!("a"), "acme", "patient_bp");
        let b = envelope_for(json!("b"), "acme", "patient_bp");
        let stdin = format!("{a}\n\n  \n{b}\n");
        let (code, stdout, stderr) =
            invoke(&["--org", "acme", "--event", "patient_bp"], &stdin, source);
        let _ = std::fs::remove_dir_all(dir);
        assert_eq!(code, EXIT_OK);
        assert_eq!(stdout, "\"a\"\n\"b\"\n");
        assert!(stderr.is_empty());
    }

    /// Strict batch: second of three bad → exit 1, exactly one stdout line.
    #[test]
    fn strict_batch_stops_after_first_failure() {
        let (source, dir) = plane_with_key();
        let a = envelope_for(json!(1), "acme", "patient_bp");
        let c = envelope_for(json!(3), "acme", "patient_bp");
        let stdin = format!("{a}\nplain\n{c}\n");
        let (code, stdout, stderr) =
            invoke(&["--org", "acme", "--event", "patient_bp"], &stdin, source);
        let _ = std::fs::remove_dir_all(dir);
        assert_eq!(code, EXIT_INPUT);
        assert_eq!(stdout, "1\n");
        assert!(stderr.contains("bad envelope"));
        assert!(!stdout.contains("3"));
    }

    /// No plaintext off stdout: stderr has class + names; neither stream has envelope or plaintext.
    #[test]
    fn no_plaintext_off_stdout() {
        let (source, dir) = plane_with_key();
        let envelope = envelope_for(json!("secret-plain"), "acme", "patient_bp");
        let (code, stdout, stderr) = invoke(
            &["--org", "other", "--event", "patient_bp", &envelope],
            "",
            source,
        );
        let _ = std::fs::remove_dir_all(dir);
        assert_eq!(code, EXIT_INPUT);
        assert!(stdout.is_empty());
        assert!(stderr.contains("authentication failed"));
        assert!(!stderr.contains(&envelope));
        assert!(!stdout.contains(&envelope));
        assert!(!stderr.contains("secret-plain"));
        assert!(!stdout.contains("secret-plain"));
    }

    #[test]
    fn positional_decrypt_compact_json() {
        let (source, dir) = plane_with_key();
        let envelope = envelope_for(json!({"n": 1}), "acme", "patient_bp");
        let (code, stdout, stderr) = invoke(
            &["--org", "acme", "--event", "patient_bp", &envelope],
            "",
            source,
        );
        let _ = std::fs::remove_dir_all(dir);
        assert_eq!(code, EXIT_OK);
        assert_eq!(stdout, "{\"n\":1}\n");
        assert!(stderr.is_empty());
    }

    #[test]
    fn org_and_event_passed_verbatim() {
        let (source, dir) = plane_with_key();
        let envelope = envelope_for(json!(true), "acme", "patient_bp");
        let (code, stdout, _) = invoke(
            &["--org", "ACME", "--event", "Patient_BP", &envelope],
            "",
            source,
        );
        let _ = std::fs::remove_dir_all(dir);
        assert_eq!(code, EXIT_OK);
        assert_eq!(stdout, "true\n");
    }

    #[test]
    fn list_keys_distinct_first_seen() {
        let a = envelope_for(json!(1), "acme", "patient_bp");
        let stdin = format!("{a}\n{a}\n");
        let (code, stdout, stderr) = invoke(&["--list-keys"], &stdin, empty_source());
        assert_eq!(code, EXIT_OK);
        assert_eq!(stdout, format!("{KEY_NAME}\n"));
        assert!(stderr.is_empty());
    }
}
