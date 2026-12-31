// SPDX-License-Identifier: Apache-2.0
//! Device login (RFC 8628) and token refresh (RFC 6749). Every request is a form POST to the
//! issuer; the issuer is named only by the URLs the person gives.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::Value;

const DEVICE_GRANT: &str = "urn:ietf:params:oauth:grant-type:device_code";
const DEFAULT_INTERVAL: u64 = 5;
const SLOW_DOWN_STEP: u64 = 5;
const DEFAULT_LIFETIME: u64 = 600;
const LOOPBACK_HOSTS: [&str; 3] = ["127.0.0.1", "[::1]", "localhost"];
pub const SESSION_EXPIRED: &str = "session expired: run stair login again";

/// A form POST to the issuer, and its status and body. The real one is `reqwest` blocking.
pub trait Issuer {
    fn post_form(&self, url: &str, form: &[(&str, &str)]) -> Result<(u16, String), String>;
}

#[derive(Clone)]
pub struct DeviceLogin {
    pub device_url: String,
    pub token_url: String,
    pub client_id: String,
    pub refresh_token: String,
    pub access_token: String,
    /// Unix seconds.
    pub expires_at: u64,
    /// Who signed in, as the issuer named them. Shown, never trusted.
    pub email: Option<String>,
}

pub fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// `Ok` for `https`, or `http` to a loopback host: a refresh token never crosses a network in
/// clear text.
pub fn https_or_loopback(url: &str) -> Result<(), String> {
    let parsed = crate::Url::parse(url).map_err(|_| format!("not a URL: {url}"))?;
    let loopback = parsed
        .host_str()
        .is_some_and(|host| LOOPBACK_HOSTS.contains(&host));
    match parsed.scheme() {
        "https" => Ok(()),
        "http" if loopback => Ok(()),
        _ => Err(format!("the issuer URL must be https: {url}")),
    }
}

fn json(body: &str) -> Value {
    serde_json::from_str(body).unwrap_or_default()
}

fn error_code(reply: &Value) -> &str {
    reply["error"].as_str().unwrap_or("request_failed")
}

/// A claim of a JWT, read without verifying it: the Table API verifies the token.
pub(crate) fn claim(token: &str, name: &str) -> Option<Value> {
    let payload = URL_SAFE_NO_PAD
        .decode(token.split('.').nth(1)?.trim_end_matches('='))
        .ok()?;
    serde_json::from_slice::<Value>(&payload)
        .ok()?
        .get(name)
        .cloned()
}

/// `base` with the tokens of a successful grant. A reply with no refresh token keeps the old one.
fn issued(base: &DeviceLogin, reply: &Value, now: u64) -> Result<DeviceLogin, String> {
    let text = |key: &str| reply[key].as_str().filter(|value| !value.is_empty());
    let access = text("access_token").ok_or("the issuer sent no access token")?;
    let refresh = text("refresh_token").unwrap_or(&base.refresh_token);
    if refresh.is_empty() {
        return Err("the issuer sent no refresh token".into());
    }
    let expires_at = match reply["expires_in"].as_u64() {
        Some(seconds) => now + seconds,
        None => claim(access, "exp")
            .and_then(|exp| exp.as_u64())
            .unwrap_or(now),
    };
    Ok(DeviceLogin {
        refresh_token: refresh.to_owned(),
        access_token: access.to_owned(),
        expires_at,
        email: reply["user"]["email"]
            .as_str()
            .map(str::to_owned)
            .or_else(|| claim(access, "email")?.as_str().map(str::to_owned))
            .or_else(|| base.email.clone()),
        ..base.clone()
    })
}

/// RFC 8628: prints the user code and URL to `say`, polls until approval, denial or expiry.
pub fn login(
    issuer: &dyn Issuer,
    device_url: &str,
    token_url: &str,
    client_id: &str,
    say: &mut dyn FnMut(&str),
    now: &dyn Fn() -> u64,
    sleep: &dyn Fn(u64),
) -> Result<DeviceLogin, String> {
    https_or_loopback(device_url)?;
    https_or_loopback(token_url)?;
    let (status, body) = issuer.post_form(device_url, &[("client_id", client_id)])?;
    let start = json(&body);
    if status != 200 {
        return Err(format!("login failed: {}", error_code(&start)));
    }
    let text = |key: &str| start[key].as_str().filter(|value| !value.is_empty());
    let device_code = text("device_code").ok_or("the issuer sent no device code")?;
    match (
        text("verification_uri_complete"),
        text("verification_uri"),
        text("user_code"),
    ) {
        (Some(complete), _, _) => say(&format!("Open {complete} to approve this login")),
        (None, Some(uri), Some(code)) => say(&format!("Open {uri} and enter the code {code}")),
        _ => return Err("the issuer sent no verification URL".into()),
    }
    let deadline = now() + start["expires_in"].as_u64().unwrap_or(DEFAULT_LIFETIME);
    let mut interval = start["interval"].as_u64().unwrap_or(DEFAULT_INTERVAL);
    let base = DeviceLogin {
        device_url: device_url.to_owned(),
        token_url: token_url.to_owned(),
        client_id: client_id.to_owned(),
        refresh_token: String::new(),
        access_token: String::new(),
        expires_at: 0,
        email: None,
    };
    loop {
        let form = [
            ("grant_type", DEVICE_GRANT),
            ("device_code", device_code),
            ("client_id", client_id),
        ];
        let (status, body) = issuer.post_form(token_url, &form)?;
        let reply = json(&body);
        if status == 200 {
            return issued(&base, &reply, now());
        }
        match error_code(&reply) {
            "authorization_pending" => {}
            "slow_down" => interval += SLOW_DOWN_STEP,
            other => return Err(format!("login failed: {other}")),
        }
        sleep(interval);
        if now() >= deadline {
            return Err("login failed: the code expired".into());
        }
    }
}

/// One refresh grant; the reply's refresh token replaces the old one when present.
pub fn refresh(issuer: &dyn Issuer, saved: &DeviceLogin, now: u64) -> Result<DeviceLogin, String> {
    https_or_loopback(&saved.token_url)?;
    let form = [
        ("grant_type", "refresh_token"),
        ("refresh_token", saved.refresh_token.as_str()),
        ("client_id", saved.client_id.as_str()),
    ];
    let (status, body) = issuer.post_form(&saved.token_url, &form)?;
    if status != 200 {
        return Err(SESSION_EXPIRED.into());
    }
    issued(saved, &json(&body), now).map_err(|_| SESSION_EXPIRED.to_owned())
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::VecDeque;

    use super::*;

    type Call = (String, Vec<(String, String)>);

    /// Answers from a script and records each request.
    struct Scripted {
        replies: RefCell<VecDeque<(u16, String)>>,
        calls: RefCell<Vec<Call>>,
    }

    impl Issuer for Scripted {
        fn post_form(&self, url: &str, form: &[(&str, &str)]) -> Result<(u16, String), String> {
            let form = form
                .iter()
                .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                .collect();
            self.calls.borrow_mut().push((url.to_owned(), form));
            self.replies
                .borrow_mut()
                .pop_front()
                .ok_or("script ran out".into())
        }
    }

    fn scripted(replies: &[(u16, &str)]) -> Scripted {
        Scripted {
            replies: RefCell::new(replies.iter().map(|(s, b)| (*s, (*b).to_owned())).collect()),
            calls: RefCell::default(),
        }
    }

    const START: &str = r#"{"device_code":"dc","user_code":"UC","verification_uri":"https://i/d","verification_uri_complete":"https://i/d?c=UC","expires_in":600}"#;
    const PENDING: (u16, &str) = (400, r#"{"error":"authorization_pending"}"#);
    const TOKENS: (u16, &str) = (
        200,
        r#"{"access_token":"a1","refresh_token":"r1","expires_in":300}"#,
    );

    /// Runs `login` with a clock that moves only when the sleeper runs; returns the sleeps.
    fn run_login(
        issuer: &Scripted,
        device_url: &str,
    ) -> (Result<DeviceLogin, String>, Vec<u64>, Vec<String>) {
        let clock = Cell::new(1_000);
        let sleeps = RefCell::new(Vec::new());
        let mut said = Vec::new();
        let result = login(
            issuer,
            device_url,
            "https://i/token",
            "cid",
            &mut |line| said.push(line.to_owned()),
            &|| clock.get(),
            &|seconds| {
                sleeps.borrow_mut().push(seconds);
                clock.set(clock.get() + seconds);
            },
        );
        (result, sleeps.into_inner(), said)
    }

    #[test]
    fn device_login_waits_through_pending_and_sends_forms() {
        let issuer = scripted(&[(200, START), PENDING, PENDING, TOKENS]);
        let (result, sleeps, said) = run_login(&issuer, "https://i/device");
        let granted = result.unwrap();
        assert_eq!(sleeps, [5, 5]);
        assert_eq!(said, ["Open https://i/d?c=UC to approve this login"]);
        assert_eq!(
            (
                granted.access_token.as_str(),
                granted.refresh_token.as_str()
            ),
            ("a1", "r1")
        );
        assert_eq!(granted.expires_at, 1_010 + 300);
        let calls = issuer.calls.borrow();
        let pair = |k: &str, v: &str| (k.to_owned(), v.to_owned());
        assert_eq!(
            calls[0],
            (
                "https://i/device".to_owned(),
                vec![pair("client_id", "cid")]
            )
        );
        assert_eq!(
            calls[1].1,
            [
                pair("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                pair("device_code", "dc"),
                pair("client_id", "cid"),
            ]
        );
    }

    #[test]
    fn device_login_slow_down_adds_five_seconds() {
        let slow = (400, r#"{"error":"slow_down"}"#);
        let issuer = scripted(&[(200, START), slow, TOKENS]);
        assert_eq!(run_login(&issuer, "https://i/device").1, [10]);
    }

    #[test]
    fn device_login_prints_the_code_when_there_is_no_complete_uri() {
        let start = r#"{"device_code":"dc","user_code":"UC","verification_uri":"https://i/d"}"#;
        let (result, _, said) = run_login(&scripted(&[(200, start), TOKENS]), "https://i/device");
        result.unwrap();
        assert_eq!(said, ["Open https://i/d and enter the code UC"]);
    }

    #[test]
    fn device_login_stops_on_denial_expiry_and_any_other_error() {
        for code in ["access_denied", "expired_token", "server_error"] {
            let body = format!(r#"{{"error":"{code}"}}"#);
            let issuer = scripted(&[(200, START), (400, &body)]);
            let error = run_login(&issuer, "https://i/device").0.err().expect(code);
            assert_eq!(error, format!("login failed: {code}"));
        }
        let short = START.replace("600", "12");
        let issuer = scripted(&[(200, &short), PENDING, PENDING, PENDING, PENDING]);
        let (result, sleeps, _) = run_login(&issuer, "https://i/device");
        assert!(result.is_err());
        assert_eq!(sleeps, [5, 5, 5]);
    }

    #[test]
    fn device_login_and_refresh_refuse_clear_text_issuers_before_any_request() {
        let issuer = scripted(&[]);
        assert!(
            run_login(&issuer, "http://issuer.example/device")
                .0
                .is_err()
        );
        let saved = DeviceLogin {
            device_url: "https://i/device".into(),
            token_url: "http://issuer.example/token".into(),
            client_id: "cid".into(),
            refresh_token: "r0".into(),
            access_token: "a0".into(),
            expires_at: 0,
            email: None,
        };
        assert!(refresh(&issuer, &saved, 0).is_err());
        assert!(issuer.calls.borrow().is_empty());

        let loopback = scripted(&[(200, START), TOKENS]);
        assert!(run_login(&loopback, "http://127.0.0.1:9/device").0.is_ok());
        for url in ["http://[::1]:9/x", "http://localhost/x"] {
            assert!(https_or_loopback(url).is_ok(), "{url}");
        }
    }
}
