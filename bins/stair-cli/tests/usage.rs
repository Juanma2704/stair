// SPDX-License-Identifier: Apache-2.0
//! V16: `stair usage` sends the usage route with the flags as the query and prints the reply.

use std::cell::RefCell;

use stair_cli::{Console, Http, HttpReply, HttpRequest, Method, run};

struct Fake {
    seen: RefCell<Vec<HttpRequest>>,
    status: u16,
    body: &'static str,
}

impl Http for Fake {
    fn send(&self, r: HttpRequest) -> Result<HttpReply, String> {
        self.seen.borrow_mut().push(r);
        Ok(HttpReply {
            status: self.status,
            etag: None,
            body: self.body.to_owned(),
        })
    }
}

struct NoTerminal;

impl Console for NoTerminal {
    fn confirm(&self, _question: &str) -> Option<bool> {
        None
    }
}

fn stair(args: &[&str], http: &Fake) -> (i32, String, String) {
    let args: Vec<String> = ["stair"]
        .iter()
        .chain(args)
        .map(|word| (*word).to_owned())
        .collect();
    let env = |key: &str| match key {
        "STAIR_URL" => Some("http://host:8080/".to_owned()),
        "STAIR_TOKEN" => Some("tok".to_owned()),
        _ => None,
    };
    let dir = std::env::temp_dir();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(&args, &env, &dir, &mut out, &mut err, http, &NoTerminal);
    (
        code,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

#[test]
fn usage_sends_the_route_with_the_flags_and_prints_the_rows() {
    let http = Fake {
        seen: RefCell::default(),
        status: 200,
        body: r#"{"rows":[{"unit":"requests","value":7}]}"#,
    };
    let (code, out, _) = stair(
        &[
            "usage",
            "--org",
            "acme",
            "--from",
            "2026-12-01T00:00:00Z",
            "--to",
            "2027-01-01T00:00:00Z",
            "--granularity",
            "month",
            "--unit",
            "requests",
        ],
        &http,
    );
    assert_eq!(code, 0);
    assert_eq!(out, "{\"rows\":[{\"unit\":\"requests\",\"value\":7}]}\n");
    let seen = http.seen.borrow();
    assert_eq!(seen[0].method, Method::GET);
    assert_eq!(seen[0].url.path(), "/v1/orgs/acme/usage");
    assert_eq!(
        seen[0].url.query(),
        Some(
            "from=2026-12-01T00%3A00%3A00Z&to=2027-01-01T00%3A00%3A00Z&granularity=month&unit=requests"
        )
    );
}

#[test]
fn usage_refuses_a_stray_word_and_a_server_refusal() {
    let http = Fake {
        seen: RefCell::default(),
        status: 403,
        body: r#"{"error":{"code":"forbidden","message":"no"}}"#,
    };
    let (code, _, _) = stair(&["usage", "--org", "acme", "--when", "now"], &http);
    assert_eq!(code, 2);
    assert!(http.seen.borrow().is_empty());
    let (code, out, _) = stair(&["usage", "--org", "acme"], &http);
    assert_eq!(code, 1);
    assert!(out.is_empty());
}
