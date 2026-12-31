// SPDX-License-Identifier: Apache-2.0
//! `stair sources …` (P14.6): The integration layer's connector sources over the Table API's forward,
//! `/v1/orgs/{org}/sources`, and `sources destinations list|delete` over the core's
//! `/v1/orgs/{org}/source-destinations` routes, for org admins. No command reaches
//! `…/sources/allowances`: an allowance is a person's to write in the console (O1), and a source
//! name is checked here, so a name can never point a write at that path.

use serde_json::Value;

use crate::args::{Command, Print, call, org_flag};
use crate::{Failure, Method, usage};

const USAGE: &str = "usage: stair sources list | connectors | get <name> | create <name> --spec <object> | \
     update <name> --spec <object> | delete <name> | run <name> | pause <name> | resume <name> | \
     preview --spec <object> | destinations list | destinations delete <id> [--org o]";
/// Names the integration layer reserves under `/sources` (program § the integration layer's source API).
const RESERVED: [&str; 3] = ["connectors", "previews", "allowances"];

/// The words after `sources`.
pub(crate) fn parse(rest: &[&str]) -> Result<Command, Failure> {
    let (words, org) = org_flag(rest);
    let (method, path, body, print) = match words.as_slice() {
        ["list"] => (Method::GET, vec!["sources"], None, Print::Body),
        ["connectors"] => (
            Method::GET,
            vec!["sources", "connectors"],
            None,
            Print::Body,
        ),
        ["get", name] => (
            Method::GET,
            vec!["sources", named(name)?],
            None,
            Print::Body,
        ),
        ["create", name, "--spec", text] => {
            let mut body = object(text)?;
            body.insert("name".to_owned(), Value::from(named(name)?));
            (Method::POST, vec!["sources"], Some(body), Print::Body)
        }
        ["update", name, "--spec", text] => (
            Method::PATCH,
            vec!["sources", named(name)?],
            Some(object(text)?),
            Print::Body,
        ),
        ["delete", name] => (
            Method::DELETE,
            vec!["sources", named(name)?],
            None,
            Print::Ok,
        ),
        ["run", name] => (
            Method::POST,
            vec!["sources", named(name)?, "runs"],
            None,
            Print::Body,
        ),
        [verb @ ("pause" | "resume"), name] => (
            Method::POST,
            vec!["sources", named(name)?, *verb],
            None,
            Print::Body,
        ),
        ["preview", "--spec", text] => (
            Method::POST,
            vec!["sources", "previews"],
            Some(object(text)?),
            Print::Body,
        ),
        ["destinations", "list"] => (Method::GET, vec!["source-destinations"], None, Print::Body),
        ["destinations", "delete", id] => (
            Method::DELETE,
            vec!["source-destinations", destination(id)?],
            None,
            Print::Ok,
        ),
        _ => return Err(usage(USAGE)),
    };
    Ok(call(org, method, &path, body.map(Value::Object), print))
}

/// `[a-z][a-z0-9_]{0,62}` and not reserved.
fn named(name: &str) -> Result<&str, Failure> {
    let bytes = name.as_bytes();
    let plain = (1..=63).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_');
    if plain && !RESERVED.contains(&name) {
        Ok(name)
    } else {
        Err(usage(format!(
            "source name `{name}`: 1 to 63 of a-z, 0-9 and _, starting with a letter, and not connectors, previews or allowances"
        )))
    }
}

/// A destination id: `[a-z0-9]{8,32}`.
fn destination(id: &str) -> Result<&str, Failure> {
    let plain = (8..=32).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    if plain {
        Ok(id)
    } else {
        Err(usage(format!(
            "destination id `{id}`: 8 to 32 of a-z and 0-9"
        )))
    }
}

fn object(text: &str) -> Result<serde_json::Map<String, Value>, Failure> {
    match serde_json::from_str(text) {
        Ok(Value::Object(map)) => Ok(map),
        _ => Err(usage("--spec must be a JSON object")),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;
    use crate::{Console, Http, HttpReply, HttpRequest};

    /// The method, path under `/v1/orgs/{org}`, body and print of one `sources` command.
    fn parsed(words: &[&str]) -> Result<(Method, Vec<String>, Option<Value>, bool), String> {
        match parse(words) {
            Ok(Command::Call {
                method,
                path,
                body,
                print,
                from_root: false,
                ..
            }) => Ok((
                method,
                path,
                body.map(|text| serde_json::from_str(&text).unwrap()),
                matches!(print, Print::Body),
            )),
            Ok(_) => panic!("not an org call"),
            Err(failure) => Err(failure.message),
        }
    }

    #[test]
    fn each_command_is_one_request_to_its_path() {
        let cases: [(&[&str], Method, &str, bool); 12] = [
            (&["connectors"], Method::GET, "sources/connectors", true),
            (
                &["pause", "billing"],
                Method::POST,
                "sources/billing/pause",
                true,
            ),
            (
                &["resume", "billing"],
                Method::POST,
                "sources/billing/resume",
                true,
            ),
            (&["list"], Method::GET, "sources", true),
            (&["get", "billing"], Method::GET, "sources/billing", true),
            (
                &["create", "billing", "--spec", r#"{"connector":"stripe"}"#],
                Method::POST,
                "sources",
                true,
            ),
            (
                &["update", "billing", "--spec", "{}"],
                Method::PATCH,
                "sources/billing",
                true,
            ),
            (
                &["delete", "billing"],
                Method::DELETE,
                "sources/billing",
                false,
            ),
            (
                &["run", "billing"],
                Method::POST,
                "sources/billing/runs",
                true,
            ),
            (
                &["preview", "--spec", "{}"],
                Method::POST,
                "sources/previews",
                true,
            ),
            (
                &["destinations", "list"],
                Method::GET,
                "source-destinations",
                true,
            ),
            (
                &["destinations", "delete", "abc12345"],
                Method::DELETE,
                "source-destinations/abc12345",
                false,
            ),
        ];
        for (words, method, path, body) in cases {
            let (got_method, got_path, _, prints_body) = parsed(words).unwrap();
            assert_eq!(got_method, method, "{words:?}");
            assert_eq!(got_path.join("/"), path, "{words:?}");
            assert_eq!(prints_body, body, "{words:?}");
        }
        let (_, _, body, _) = parsed(&[
            "create",
            "billing",
            "--spec",
            r#"{"connector":"stripe","name":"x"}"#,
        ])
        .unwrap();
        assert_eq!(
            body.unwrap(),
            serde_json::json!({"connector": "stripe", "name": "billing"})
        );
        for bad in [
            &["create", "billing", "--spec", "[1]"][..],
            &["create", "billing"],
            &["preview", "--spec", "nope"],
            &["destinations", "delete", "--org"],
            &["pause"],
            &["resume", "connectors"],
        ] {
            assert!(parsed(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_destination_id_outside_the_pattern_is_a_usage_error() {
        for id in [
            "abc1234",
            "ABC12345",
            "abc-1234",
            "../abc12345",
            &"a".repeat(33),
        ] {
            let words = ["destinations", "delete", id];
            assert!(parsed(&words).is_err(), "{id}");
        }
        assert!(parsed(&["destinations", "delete", &"a".repeat(32)]).is_ok());
    }

    struct Record(RefCell<Vec<HttpRequest>>);

    impl Http for Record {
        fn send(&self, r: HttpRequest) -> Result<HttpReply, String> {
            self.0.borrow_mut().push(r);
            Ok(HttpReply {
                status: 200,
                etag: None,
                body: r#"{"run_id":"r1"}"#.to_owned(),
            })
        }
    }

    struct NoConsole;

    impl Console for NoConsole {
        fn confirm(&self, _: &str) -> Option<bool> {
            None
        }
    }

    #[test]
    fn a_run_goes_to_the_forward_path_of_the_named_org() {
        let http = Record(RefCell::new(Vec::new()));
        let env = |key: &str| match key {
            "STAIR_URL" => Some("http://stair.test/base".to_owned()),
            "STAIR_TOKEN" => Some("tok".to_owned()),
            _ => None,
        };
        let args: Vec<String> = ["stair", "sources", "run", "billing", "--org", "acme"]
            .map(str::to_owned)
            .to_vec();
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let dir = std::env::temp_dir();
        let code = crate::run(&args, &env, &dir, &mut out, &mut err, &http, &NoConsole);
        assert_eq!(code, 0, "{}", String::from_utf8_lossy(&err));
        let sent = http.0.borrow();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].method, Method::POST);
        assert_eq!(
            sent[0].url.as_str(),
            "http://stair.test/base/v1/orgs/acme/sources/billing/runs"
        );
        assert_eq!(String::from_utf8_lossy(&out), "{\"run_id\":\"r1\"}\n");
    }

    /// V24: no command writes an allowance. Every form, with reserved names and path text as
    /// the name, either is refused or sends a `GET`, or a request outside `sources/allowances`.
    #[test]
    fn v24_no_command_writes_an_allowance() {
        for name in [
            "allowances",
            "allowances/a1",
            "../allowances",
            "Allowances",
            "billing",
        ] {
            let forms: [&[&str]; 10] = [
                &["get", name],
                &["create", name, "--spec", "{}"],
                &["update", name, "--spec", "{}"],
                &["delete", name],
                &["run", name],
                &["pause", name],
                &["resume", name],
                &["preview", "--spec", "{}"],
                &["destinations", "delete", name],
                &["list"],
            ];
            for words in forms {
                let Ok((method, path, _, _)) = parsed(words) else {
                    continue;
                };
                let writes_allowance = path.first().is_some_and(|s| s == "sources")
                    && path.get(1).is_some_and(|s| s == "allowances");
                assert!(method == Method::GET || !writes_allowance, "{words:?}");
            }
        }
        for words in [
            &["delete", "allowances"][..],
            &["update", "allowances", "--spec", "{}"],
            &["create", "allowances", "--spec", "{}"],
        ] {
            assert!(parsed(words).is_err(), "{words:?}");
        }
    }
}
