// SPDX-License-Identifier: Apache-2.0
//! Access tokens (P17.4 D1, D5, D11, D13): `stair-access.<id>.<secret>`. This module owns the
//! token's form, the cached rows, both ages and the bound on lookups (PD2).

use std::collections::HashMap;
use std::mem;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};
use stair_control::{AccessTokenLookup, CredentialClient, FetchError, ct_eq};
use stair_table::{OrgId, Principal, TableError};
use tokio::sync::watch;
use tokio::time::timeout;
use tonic::Code;
use uuid::Uuid;

use super::{RouteClass, UNAVAILABLE_RETRY_AFTER};

pub(crate) const PREFIX: &str = "stair-access.";
/// A row this young is used with no lookup, so a revoke takes this long (D13).
const FRESH: Duration = Duration::from_secs(30);
/// A row this young is used when the controller cannot be asked.
const STALE: Duration = Duration::from_secs(90);
/// How long a request with such a row waits for its lookup (P13.11 D4).
const REFRESH_LIMIT: Duration = Duration::from_secs(1);
const MAX_ROWS: usize = 4096;
const MAX_LOOKUPS: usize = 8;
const SECRET_DIGITS: usize = 64;

/// A verified token. Its fields are private: only this module makes one, and its person is never a
/// superadmin (D1).
#[derive(Clone, Debug)]
pub struct AccessToken {
    id: Uuid,
    person: Principal,
    project: Option<OrgId>,
}

impl AccessToken {
    pub fn id(&self) -> Uuid {
        self.id
    }

    pub fn person(&self) -> &Principal {
        &self.person
    }

    /// The one project the token is limited to, if any.
    pub fn project(&self) -> Option<&OrgId> {
        self.project.as_ref()
    }

    /// D11 and AT-6. `path_org` comes from the path, never from a header.
    pub fn may_reach(&self, class: RouteClass, path_org: Option<&OrgId>) -> Result<(), TableError> {
        let Some(project) = &self.project else {
            return Ok(());
        };
        match path_org {
            Some(org) if org == project => Ok(()),
            Some(_) => Err(TableError::NotFound),
            None if matches!(class, RouteClass::Schema | RouteClass::OwnProjects) => Ok(()),
            None => Err(TableError::Unauthorized),
        }
    }
}

/// One controller row, parsed once: a person that is not `user:<sub>` never becomes one.
#[derive(Clone)]
struct Row {
    /// When the lookup that brought it started.
    fetched: Instant,
    person: Principal,
    sha256: [u8; 32],
    project: Option<OrgId>,
    expires_at: i64,
}

impl Row {
    fn parse(found: AccessTokenLookup, fetched: Instant) -> Option<Self> {
        let sub = found.person.strip_prefix("user:")?;
        Some(Self {
            fetched,
            person: Principal::user(sub, false)?,
            sha256: found.sha256,
            project: found.project.map(OrgId::new),
            expires_at: found.expires_at,
        })
    }
}

#[derive(Clone)]
enum LookupAnswer {
    Found(Row),
    Missing,
    Unreachable,
}

type PendingLookup = watch::Receiver<Option<LookupAnswer>>;

#[derive(Default)]
struct State {
    rows: HashMap<Uuid, Row>,
    in_flight: HashMap<Uuid, PendingLookup>,
    /// True while lookups are failing or slow: no usable row waits, and the outage logs once.
    failing: bool,
}

impl State {
    fn row_younger_than(&self, id: Uuid, age: Duration, now: Instant) -> Option<Row> {
        self.rows
            .get(&id)
            .filter(|row| now.saturating_duration_since(row.fetched) < age)
            .cloned()
    }

    /// At `MAX_ROWS`, drops the rows too old to serve, then the oldest one.
    fn insert(&mut self, id: Uuid, row: Row) {
        if self.rows.len() >= MAX_ROWS && !self.rows.contains_key(&id) {
            self.rows
                .retain(|_, held| row.fetched.saturating_duration_since(held.fetched) < STALE);
            if self.rows.len() >= MAX_ROWS
                && let Some(oldest) = self
                    .rows
                    .iter()
                    .min_by_key(|(_, held)| held.fetched)
                    .map(|(id, _)| *id)
            {
                self.rows.remove(&oldest);
            }
        }
        self.rows.insert(id, row);
    }

    /// What a finished lookup leaves behind. The row's age counts from `asked`, so a revoke that
    /// lands during the lookup still ends the token in 30 seconds.
    fn settle(
        &mut self,
        id: Uuid,
        asked: Instant,
        found: Result<Option<AccessTokenLookup>, FetchError>,
    ) -> LookupAnswer {
        self.in_flight.remove(&id);
        // `None`: the controller answered, but with a row that cannot be read.
        let code = match found {
            Ok(Some(found)) => match Row::parse(found, asked) {
                Some(row) => {
                    self.failing = false;
                    self.insert(id, row.clone());
                    return LookupAnswer::Found(row);
                }
                None => None,
            },
            Ok(None) => {
                self.failing = false;
                self.rows.remove(&id);
                return LookupAnswer::Missing;
            }
            Err(FetchError::Rpc(status)) => Some(status.code()),
            Err(_) => None,
        };
        self.fail(code);
        LookupAnswer::Unreachable
    }

    fn fail(&mut self, code: Option<Code>) {
        if !mem::replace(&mut self.failing, true) {
            tracing::warn!(?code, "access token lookup failed");
        }
    }
}

fn locked(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// `None` when the lookup task ended with no answer.
async fn answer_of(mut pending: PendingLookup) -> Option<LookupAnswer> {
    pending
        .wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|answer| answer.clone())
}

/// A token id in its one accepted form, a canonical lowercase UUID.
pub(crate) fn parse_token_id(text: &str) -> Option<Uuid> {
    Uuid::parse_str(text)
        .ok()
        .filter(|id| id.hyphenated().to_string() == text)
}

/// `<id>.<secret>`: a token id and 64 lowercase hex digits.
fn parse(rest: &str) -> Option<(Uuid, &str)> {
    let (id_text, secret) = rest.split_once('.')?;
    let id = parse_token_id(id_text)?;
    let hex = secret.len() == SECRET_DIGITS
        && secret
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    hex.then_some((id, secret))
}

pub(crate) struct AccessTokens {
    credentials: CredentialClient,
    state: Arc<Mutex<State>>,
}

impl AccessTokens {
    pub(crate) fn new(credentials: CredentialClient) -> Self {
        Self {
            credentials,
            state: Arc::default(),
        }
    }

    /// `rest` is `<id>.<secret>`. `Unauthenticated` for a malformed, unknown, wrong or expired
    /// token; `Unavailable` when no usable row can be had.
    pub(crate) async fn verify(&self, rest: &str) -> Result<AccessToken, TableError> {
        self.verify_at(rest, Instant::now(), SystemTime::now())
            .await
    }

    /// `verify` for a request that arrived at `now` on the process clock and `wall` on the wall
    /// clock.
    async fn verify_at(
        &self,
        rest: &str,
        now: Instant,
        wall: SystemTime,
    ) -> Result<AccessToken, TableError> {
        let (id, secret) = parse(rest).ok_or(TableError::Unauthenticated)?;
        let started = Instant::now();
        let row = self.row(id, now).await?;
        let hash: [u8; 32] = Sha256::digest(secret.as_bytes()).into();
        let matches = ct_eq(&hash, &row.sha256);
        // Cached rows included, at the time the row is at hand (D5).
        let live = (wall + started.elapsed())
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|since| i64::try_from(since.as_secs()).ok())
            .is_some_and(|seconds| seconds < row.expires_at);
        if !(matches && live) {
            return Err(TableError::Unauthenticated);
        }
        Ok(AccessToken {
            id,
            person: row.person,
            project: row.project,
        })
    }

    /// The row to compare with (D13): a fresh cached one, else the controller's, else a stale one.
    /// A row young enough to serve waits for the controller at most [`REFRESH_LIMIT`], and not at
    /// all while lookups fail.
    async fn row(&self, id: Uuid, now: Instant) -> Result<Row, TableError> {
        let (pending, usable, failing) = {
            let mut state = locked(&self.state);
            if let Some(row) = state.row_younger_than(id, FRESH, now) {
                return Ok(row);
            }
            let pending = match state.in_flight.get(&id) {
                Some(pending) => Some(pending.clone()),
                None if state.in_flight.len() < MAX_LOOKUPS => {
                    Some(self.start_lookup(&mut state, id, now))
                }
                // Full: never wait.
                None => None,
            };
            let usable = state.row_younger_than(id, STALE, now).is_some();
            (pending, usable, state.failing)
        };
        if let Some(pending) = pending
            && !(usable && failing)
        {
            let answer = if usable {
                let waited = timeout(REFRESH_LIMIT, answer_of(pending)).await;
                waited.unwrap_or_else(|_| {
                    locked(&self.state).fail(Some(Code::DeadlineExceeded));
                    None
                })
            } else {
                answer_of(pending).await
            };
            match answer {
                Some(LookupAnswer::Found(row)) => return Ok(row),
                Some(LookupAnswer::Missing) => return Err(TableError::Unauthenticated),
                Some(LookupAnswer::Unreachable) | None => {}
            }
        }
        // The age counts at arrival, so the wait above never ages a usable row out.
        locked(&self.state)
            .row_younger_than(id, STALE, now)
            .ok_or(TableError::Unavailable {
                retry_after: UNAVAILABLE_RETRY_AFTER,
            })
    }

    /// One lookup in its own task, so a caller that disconnects never holds its slot.
    fn start_lookup(&self, state: &mut State, id: Uuid, now: Instant) -> PendingLookup {
        let (answered, pending) = watch::channel(None);
        state.in_flight.insert(id, pending.clone());
        let credentials = self.credentials.clone();
        let shared = Arc::clone(&self.state);
        tokio::spawn(async move {
            let found = credentials.access_token(&id.to_string()).await;
            let answer = locked(&shared).settle(id, now, found);
            // No receiver left: every caller disconnected.
            let _ = answered.send(Some(answer));
        });
        pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::fixture::{
        NoAuthority, deploy_token, enforcing_with, issuer_token, mint_access_token, roster,
        service_token, with_deploy_key,
    };
    use crate::auth::{Authn, Credential};
    use crate::tokens::fake::FakeControl;

    async fn tokens() -> (FakeControl, Arc<AccessTokens>) {
        let control = FakeControl::default();
        let tokens = Arc::new(AccessTokens::new(control.client().await));
        (control, tokens)
    }

    /// Seeds `ana`'s token `number` and gives the part after the prefix.
    fn seeded(control: &FakeControl, number: u128) -> String {
        mint_access_token(control, number, "user:ana", None)
            .strip_prefix(PREFIX)
            .unwrap()
            .to_owned()
    }

    /// A well-formed token no row answers.
    fn unknown(number: u128) -> String {
        format!("{}.{}", Uuid::from_u128(number), "a".repeat(SECRET_DIGITS))
    }

    async fn at(
        tokens: &AccessTokens,
        rest: &str,
        start: Instant,
        seconds: u64,
    ) -> Result<AccessToken, TableError> {
        let now = start + Duration::from_secs(seconds);
        tokio::time::timeout(
            Duration::from_secs(5),
            tokens.verify_at(rest, now, SystemTime::now()),
        )
        .await
        .expect("verify answers")
    }

    fn refused(result: &Result<AccessToken, TableError>) -> bool {
        matches!(result, Err(TableError::Unauthenticated))
    }

    fn unavailable(result: &Result<AccessToken, TableError>) -> bool {
        matches!(
            result,
            Err(TableError::Unavailable { retry_after }) if *retry_after == Duration::from_secs(1)
        )
    }

    async fn until(mut done: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("reached");
    }

    // V15
    #[tokio::test]
    async fn access_token_a_cached_row_is_refused_at_its_expiry_second() {
        let (control, tokens) = tokens().await;
        let id = Uuid::from_u128(1).to_string();
        let secret = "b".repeat(SECRET_DIGITS);
        control.add_access_token(&id, "user:ana", &secret, None, 1000);
        let rest = format!("{id}.{secret}");
        let now = Instant::now();
        let wall = |seconds| UNIX_EPOCH + Duration::from_secs(seconds);

        assert!(tokens.verify_at(&rest, now, wall(999)).await.is_ok());
        assert!(refused(&tokens.verify_at(&rest, now, wall(1000)).await));
        assert_eq!(control.access_lookups(), 1);
    }

    // V16
    #[tokio::test]
    async fn access_token_a_revoked_row_ends_at_30_seconds() {
        let (control, tokens) = tokens().await;
        let rest = seeded(&control, 1);
        let start = Instant::now();

        assert!(at(&tokens, &rest, start, 0).await.is_ok());
        control.remove_access_token(&Uuid::from_u128(1).to_string());
        assert!(at(&tokens, &rest, start, 29).await.is_ok());
        assert!(refused(&at(&tokens, &rest, start, 30).await));
        // The 401 dropped the row, so an outage does not bring it back.
        control.fail_access_lookups(Some(Code::Unavailable));
        assert!(unavailable(&at(&tokens, &rest, start, 45).await));
    }

    // V17
    #[tokio::test]
    async fn access_token_an_outage_serves_a_row_for_90_seconds_and_no_other_credential_fails() {
        let control = with_deploy_key(roster());
        let rest = seeded(&control, 1);
        let authn = enforcing_with(control.ready_client().await, "", Arc::new(NoAuthority)).await;
        let start = Instant::now();
        assert!(at(&authn.access, &rest, start, 0).await.is_ok());

        for code in [
            Code::Unavailable,
            Code::Unimplemented,
            Code::DeadlineExceeded,
        ] {
            control.fail_access_lookups(Some(code));
            assert!(at(&authn.access, &rest, start, 89).await.is_ok(), "{code}");
            assert!(
                unavailable(&at(&authn.access, &rest, start, 90).await),
                "{code}"
            );
            assert!(
                unavailable(&at(&authn.access, &unknown(2), start, 0).await),
                "{code}"
            );
        }
        for token in [
            service_token("integrations", "acme"),
            deploy_token("web", "acme"),
            issuer_token("ana"),
        ] {
            assert!(credential(&authn, &token).await.is_ok());
        }
    }

    async fn credential(authn: &Authn, token: &str) -> Result<Credential, TableError> {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
        authn.credential(&headers, Some(&OrgId::new("acme"))).await
    }

    /// V30: a token of 89 s is answered while nobody leads, and only the first request waits.
    #[tokio::test]
    async fn p1311_a_usable_row_waits_one_second_once_while_nobody_leads() {
        let (control, tokens) = tokens().await;
        let rest = seeded(&control, 1);
        let start = Instant::now();
        assert!(at(&tokens, &rest, start, 0).await.is_ok());
        control.hold_access_lookups(true);

        let asked = Instant::now();
        assert!(at(&tokens, &rest, start, 89).await.is_ok());
        assert!(asked.elapsed() >= REFRESH_LIMIT);
        assert!(asked.elapsed() < Duration::from_millis(1200));

        let asked = Instant::now();
        assert!(at(&tokens, &rest, start, 89).await.is_ok());
        assert!(asked.elapsed() < Duration::from_millis(500));
        control.hold_access_lookups(false);
    }

    /// V30: a token of 91 s waits for the lookup.
    #[tokio::test]
    async fn p1311_a_row_too_old_waits_for_the_lookup() {
        let (control, tokens) = tokens().await;
        let rest = seeded(&control, 1);
        let start = Instant::now();
        assert!(at(&tokens, &rest, start, 0).await.is_ok());
        control.hold_access_lookups(true);

        let late = start + Duration::from_secs(91);
        let answer = timeout(
            REFRESH_LIMIT * 2,
            tokens.verify_at(&rest, late, SystemTime::now()),
        )
        .await;

        assert!(answer.is_err(), "it waits");
        control.hold_access_lookups(false);
    }

    // V18
    #[tokio::test]
    async fn access_token_a_ninth_lookup_never_waits() {
        let control = roster();
        let rest = seeded(&control, 1);
        let authn =
            Arc::new(enforcing_with(control.ready_client().await, "", Arc::new(NoAuthority)).await);
        let start = Instant::now();
        assert!(at(&authn.access, &rest, start, 0).await.is_ok());

        control.hold_access_lookups(true);
        let held: Vec<_> = (10..18)
            .map(|number| {
                let authn = Arc::clone(&authn);
                tokio::spawn(async move { authn.access.verify(&unknown(number)).await })
            })
            .collect();
        until(|| control.access_lookups() == 9).await;

        assert!(unavailable(
            &at(&authn.access, &unknown(99), start, 0).await
        ));
        assert!(at(&authn.access, &rest, start, 60).await.is_ok());
        assert!(unavailable(&at(&authn.access, &rest, start, 90).await));
        assert_eq!(control.access_lookups(), 9);
        assert!(
            credential(&authn, &service_token("integrations", "acme"))
                .await
                .is_ok()
        );

        control.hold_access_lookups(false);
        for lookup in held {
            assert!(refused(&lookup.await.unwrap()));
        }
    }

    // V19
    #[tokio::test]
    async fn access_token_one_lookup_serves_a_burst() {
        let (control, tokens) = tokens().await;
        let rest = seeded(&control, 1);
        control.hold_access_lookups(true);
        let burst: Vec<_> = (0..50)
            .map(|_| {
                let (tokens, rest) = (Arc::clone(&tokens), rest.clone());
                tokio::spawn(async move { tokens.verify(&rest).await })
            })
            .collect();
        until(|| control.access_lookups() == 1).await;
        control.hold_access_lookups(false);

        for call in burst {
            assert!(call.await.unwrap().is_ok());
        }
        assert_eq!(control.access_lookups(), 1);
    }

    // V19
    #[tokio::test]
    async fn access_token_a_dropped_request_frees_its_slot() {
        let (control, tokens) = tokens().await;
        control.hold_access_lookups(true);
        let calls: Vec<_> = (0..8)
            .map(|number| {
                let tokens = Arc::clone(&tokens);
                tokio::spawn(async move { tokens.verify(&unknown(number)).await })
            })
            .collect();
        until(|| control.access_lookups() == 8).await;
        for call in calls {
            call.abort();
        }
        control.hold_access_lookups(false);
        until(|| locked(&tokens.state).in_flight.is_empty()).await;

        assert!(refused(&tokens.verify(&unknown(99)).await));
        assert_eq!(control.access_lookups(), 9);
    }

    // V19
    #[test]
    fn access_token_cache_holds_at_most_4096_rows() {
        let start = Instant::now();
        let row = |fetched| Row {
            fetched,
            person: Principal::user("ana", false).unwrap(),
            sha256: [0; 32],
            project: None,
            expires_at: 0,
        };
        let mut state = State::default();
        for number in 0..=4096_u32 {
            let fetched = start + Duration::from_micros(u64::from(number));
            state.insert(Uuid::from_u128(number.into()), row(fetched));
        }
        assert_eq!(state.rows.len(), 4096);
        assert!(!state.rows.contains_key(&Uuid::from_u128(0)), "oldest");

        state.insert(Uuid::from_u128(9999), row(start + Duration::from_secs(91)));
        assert_eq!(state.rows.len(), 1, "rows past 90 s go first");
    }

    // V20
    #[tokio::test]
    async fn access_token_only_the_one_form_costs_a_lookup() {
        let (control, tokens) = tokens().await;
        let rest = seeded(&control, 0xabcd_ef00);
        let (id, secret) = rest.split_once('.').unwrap();
        let malformed = [
            format!("{id}{secret}"),
            format!("{id}.{}", secret.to_uppercase()),
            format!("{}.{secret}", id.to_uppercase()),
            format!("{{{id}}}.{secret}"),
            format!("{}.{secret}", id.replace('-', "")),
            format!("{id}.{}", &secret[1..]),
            format!("{id}.{secret}0"),
            format!("{id}.{}g", &secret[1..]),
            format!("{id}."),
            format!("{id}.{secret}.x"),
        ];
        for token in malformed {
            assert!(refused(&tokens.verify(&token).await), "{token}");
        }
        assert_eq!(control.access_lookups(), 0);

        let wrong = format!("{id}.{}", "0".repeat(SECRET_DIGITS));
        assert!(refused(&tokens.verify(&wrong).await));
        let verified = tokens.verify(&rest).await.expect("the valid token");
        assert_eq!(verified.person().principal, "user:ana");
        assert!(!verified.person().superadmin);
    }

    #[tokio::test]
    async fn access_token_a_row_of_a_person_that_is_not_a_user_is_unavailable() {
        let (control, tokens) = tokens().await;
        let token = mint_access_token(&control, 1, "service:boss", None);
        let rest = token.strip_prefix(PREFIX).unwrap();
        assert!(unavailable(&tokens.verify(rest).await));
    }
}
