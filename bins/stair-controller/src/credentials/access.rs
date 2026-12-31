// SPDX-License-Identifier: Apache-2.0
//! The access-token RPCs of `StairControl` (P17.4 D4 to D6, D13). A token row holds the hash
//! of its secret; the create reply is the only message that holds the secret (AT-5).

use std::future::Future;
use std::sync::Arc;

use sha2::{Digest, Sha256};
use stair_catalog::{AccessTokenRow, AccessTokenStore, CredentialError, OrgId};
use stair_control::pb::control::{
    AccessTokenInfo, CreateAccessTokenRequest, CreateAccessTokenResponse, GetAccessTokenRequest,
    GetAccessTokenResponse, ListAccessTokensRequest, ListAccessTokensResponse,
    RevokeAccessTokenRequest, RevokeAccessTokenResponse,
};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::identity::{CallerKind, only};
use super::random_hex;
use crate::org::StairOrgService;

/// Rows one person may hold (D6).
const TOKENS_PER_PERSON: u32 = 20;
const DEFAULT_DAYS: u32 = 7;
const MAX_DAYS: u32 = 90;
const SECONDS_PER_DAY: i64 = 86_400;
/// Random bytes in a secret (256 bits, so an unsalted hash is enough).
const SECRET_BYTES: usize = 32;
/// Wire format: the Table API, the CLI and the MCP server each hold their own copy.
const PREFIX: &str = "stair-access.";

pub(crate) struct AccessTokenService {
    store: Arc<dyn AccessTokenStore>,
    /// Held across one create, so concurrent creates cannot pass the limit (PD6).
    creates: Arc<tokio::sync::Mutex<()>>,
}

fn store_failure(error: CredentialError) -> Status {
    tracing::error!(%error, "credential store failed");
    Status::internal("credential store failure")
}

/// Runs a write in its own task, so a caller that disconnects cannot stop it half way or release
/// its lock before the commit ends (PD6).
async fn spawned<T: Send + 'static>(
    write: impl Future<Output = Result<T, Status>> + Send + 'static,
) -> Result<T, Status> {
    tokio::spawn(write)
        .await
        .map_err(|_| Status::internal("access token task ended"))?
}

fn token_id(id: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(id).map_err(|_| Status::invalid_argument("access token id is malformed"))
}

fn info(row: AccessTokenRow) -> AccessTokenInfo {
    AccessTokenInfo {
        id: row.id.to_string(),
        name: row.name,
        project: row.project.map(|org| org.as_str().to_owned()),
        created_at: row.created_at,
        expires_at: row.expires_at,
    }
}

impl AccessTokenService {
    pub(crate) fn new(store: Arc<dyn AccessTokenStore>) -> Self {
        Self {
            store,
            creates: Arc::default(),
        }
    }

    pub(crate) async fn create_access_token(
        &self,
        request: Request<CreateAccessTokenRequest>,
    ) -> Result<Response<CreateAccessTokenResponse>, Status> {
        only(&request, CallerKind::TableApi)?;
        let CreateAccessTokenRequest {
            person,
            name,
            expires_in_days,
            project,
        } = request.into_inner();
        StairOrgService::check_name(&name)?;
        if !StairOrgService::is_user_creator(&person) {
            return Err(Status::invalid_argument("person must be user:<id>"));
        }
        let days = expires_in_days.unwrap_or(DEFAULT_DAYS);
        if !(1..=MAX_DAYS).contains(&days) {
            return Err(Status::invalid_argument("expiry is 1 to 90 days"));
        }
        if project.as_deref() == Some("") {
            return Err(Status::invalid_argument("project is empty"));
        }
        let secret = random_hex(SECRET_BYTES);
        let id = Uuid::new_v4();
        let created_at = chrono::Utc::now().timestamp();
        let row = AccessTokenRow {
            id,
            person,
            name,
            hash: Sha256::digest(secret.as_bytes()).into(),
            project: project.map(OrgId::new),
            created_at,
            expires_at: created_at + i64::from(days) * SECONDS_PER_DAY,
        };
        let info = info(row.clone());
        let store = Arc::clone(&self.store);
        let creates = Arc::clone(&self.creates);
        spawned(async move {
            let _one_create = creates.lock().await;
            let (person, project) = (row.person.clone(), row.project.clone());
            let inserted = store
                .insert_access_token(row, TOKENS_PER_PERSON)
                .await
                .map_err(store_failure)?;
            if !inserted {
                return Err(Status::resource_exhausted("access token limit"));
            }
            let project = project.as_ref().map(OrgId::as_str);
            tracing::info!(%id, ?person, ?project, "access token created");
            Ok(())
        })
        .await?;
        Ok(Response::new(CreateAccessTokenResponse {
            info: Some(info),
            token: format!("{PREFIX}{id}.{secret}"),
        }))
    }

    pub(crate) async fn list_access_tokens(
        &self,
        request: Request<ListAccessTokensRequest>,
    ) -> Result<Response<ListAccessTokensResponse>, Status> {
        only(&request, CallerKind::TableApi)?;
        let rows = self
            .store
            .access_tokens(&request.into_inner().person)
            .await
            .map_err(store_failure)?;
        Ok(Response::new(ListAccessTokensResponse {
            tokens: rows.into_iter().map(info).collect(),
        }))
    }

    pub(crate) async fn revoke_access_token(
        &self,
        request: Request<RevokeAccessTokenRequest>,
    ) -> Result<Response<RevokeAccessTokenResponse>, Status> {
        only(&request, CallerKind::TableApi)?;
        let RevokeAccessTokenRequest { id, person, by } = request.into_inner();
        let id = token_id(&id)?;
        let store = Arc::clone(&self.store);
        let revoked = spawned(async move {
            // Read first: the log line names the project of a row that is then gone.
            let row = store.access_token(id).await.map_err(store_failure)?;
            let revoked = store
                .delete_access_token(id, person.as_deref())
                .await
                .map_err(store_failure)?;
            if revoked {
                let project = row.and_then(|row| row.project);
                let project = project.as_ref().map(OrgId::as_str);
                tracing::info!(%id, ?by, ?project, "access token revoked");
            }
            Ok(revoked)
        })
        .await?;
        Ok(Response::new(RevokeAccessTokenResponse { revoked }))
    }

    pub(crate) async fn get_access_token(
        &self,
        request: Request<GetAccessTokenRequest>,
    ) -> Result<Response<GetAccessTokenResponse>, Status> {
        only(&request, CallerKind::TableApi)?;
        let id = token_id(&request.into_inner().id)?;
        let row = self
            .store
            .access_token(id)
            .await
            .map_err(store_failure)?
            .ok_or_else(|| Status::not_found("no access token with this id"))?;
        Ok(Response::new(GetAccessTokenResponse {
            person: row.person,
            sha256: row.hash.to_vec(),
            project: row.project.map(|org| org.as_str().to_owned()),
            expires_at: row.expires_at,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use stair_bridge::SecretSource;
    use stair_catalog::{
        CatalogStoreBackend, CredentialStore, JobSpecStore, ServiceTokenRow, SqlJobSpecStore,
        TokenKind,
    };
    use stair_control::pb::control::ListTokenHashesRequest;
    use stair_control::pb::control::stair_control_server::StairControl;
    use tokio::sync::Notify;
    use tonic::Code;

    use super::*;
    use crate::admission::AdmissionGate;
    use crate::command;
    use crate::credentials::{CredentialService, OrgSetWriter, Sealer};
    use crate::membership::StairControlService;
    use crate::registry::{WorkerEvents, WorkerRegistry};

    const ANA: &str = "user:ana";
    const BO: &str = "user:bo";

    async fn catalog() -> Arc<SqlJobSpecStore> {
        Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("an in-memory catalog always connects"),
        )
    }

    async fn fixture() -> (AccessTokenService, Arc<SqlJobSpecStore>) {
        let sql = catalog().await;
        let service = AccessTokenService::new(Arc::clone(&sql) as Arc<dyn AccessTokenStore>);
        (service, sql)
    }

    fn call_as<T>(kind: CallerKind, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.extensions_mut().insert(kind);
        request
    }

    fn call<T>(message: T) -> Request<T> {
        call_as(CallerKind::TableApi, message)
    }

    fn create_request(person: &str, name: &str, days: Option<u32>) -> CreateAccessTokenRequest {
        CreateAccessTokenRequest {
            person: person.to_owned(),
            name: name.to_owned(),
            expires_in_days: days,
            project: None,
        }
    }

    async fn create(
        service: &AccessTokenService,
        person: &str,
        name: &str,
        days: Option<u32>,
    ) -> Result<CreateAccessTokenResponse, Status> {
        service
            .create_access_token(call(create_request(person, name, days)))
            .await
            .map(Response::into_inner)
    }

    async fn listed(service: &AccessTokenService, person: &str) -> Vec<AccessTokenInfo> {
        let request = ListAccessTokensRequest {
            person: person.to_owned(),
        };
        service
            .list_access_tokens(call(request))
            .await
            .expect("lists")
            .into_inner()
            .tokens
    }

    async fn revoke(service: &AccessTokenService, id: &str, person: Option<&str>) -> bool {
        let request = RevokeAccessTokenRequest {
            id: id.to_owned(),
            person: person.map(str::to_owned),
            by: "user:root".to_owned(),
        };
        service
            .revoke_access_token(call(request))
            .await
            .expect("answers")
            .into_inner()
            .revoked
    }

    fn row(person: &str, expires_at: i64) -> AccessTokenRow {
        AccessTokenRow {
            id: Uuid::new_v4(),
            person: person.to_owned(),
            name: "seeded".to_owned(),
            hash: [1; 32],
            project: None,
            created_at: 0,
            expires_at,
        }
    }

    // V1
    #[tokio::test]
    async fn access_token_expiry_is_seven_days_by_default_and_one_to_ninety() {
        let (service, _) = fixture().await;
        for (asked, days) in [(None, 7), (Some(1), 1), (Some(90), 90)] {
            let info = create(&service, ANA, "agent", asked)
                .await
                .expect("created")
                .info
                .expect("info");
            assert_eq!(
                info.expires_at - info.created_at,
                days * SECONDS_PER_DAY,
                "{asked:?}"
            );
        }
        for bad in [0, 91] {
            let refused = create(&service, ANA, "agent", Some(bad)).await;
            assert_eq!(
                refused.expect_err("refused").code(),
                Code::InvalidArgument,
                "{bad}"
            );
        }
        assert_eq!(listed(&service, ANA).await.len(), 3);
    }

    /// The fields of every event a test emits, one text per event.
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<String>>>);

    struct FieldText(String);

    impl tracing::field::Visit for FieldText {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;
            let _ = write!(self.0, "{}={value:?} ", field.name());
        }
    }

    impl tracing::Subscriber for Captured {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = FieldText(String::new());
            event.record(&mut fields);
            self.0.lock().expect("lock").push(fields.0);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    // V2
    #[tokio::test]
    async fn access_token_secret_is_in_the_create_reply_and_nowhere_else() {
        let (service, sql) = fixture().await;
        let captured = Captured::default();
        let _scope = tracing::subscriber::set_default(captured.clone());

        let mut request = create_request(ANA, "agent", None);
        request.project = Some("shop".to_owned());
        let created = service
            .create_access_token(call(request))
            .await
            .expect("created")
            .into_inner();
        let info = created.info.expect("info");
        let rest = created.token.strip_prefix("stair-access.").expect("prefix");
        let (id, secret) = rest.split_once('.').expect("id and secret");
        assert_eq!(id, info.id);
        assert_eq!(Uuid::parse_str(id).expect("uuid").to_string(), id);
        assert_eq!(secret.len(), 64);
        assert!(
            secret
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );

        let held = service
            .get_access_token(call(GetAccessTokenRequest { id: id.to_owned() }))
            .await
            .expect("row")
            .into_inner();
        assert_eq!(held.sha256, Sha256::digest(secret.as_bytes()).to_vec());
        assert_eq!(
            (held.person.as_str(), held.project.as_deref()),
            (ANA, Some("shop"))
        );
        assert_eq!(held.expires_at, info.expires_at);

        let rows = sql.access_tokens(ANA).await.expect("rows");
        assert!(!format!("{rows:?}").contains(secret));
        let list = listed(&service, ANA).await;
        assert_eq!(list, vec![info]);
        assert!(!format!("{list:?}").contains(secret));

        assert!(revoke(&service, id, Some(ANA)).await);

        let lines = captured.0.lock().expect("lock").clone();
        assert!(lines.iter().all(|line| !line.contains(secret)), "{lines:?}");
        for (message, who) in [
            ("access token created", "person="),
            ("access token revoked", "by="),
        ] {
            let logged: Vec<_> = lines.iter().filter(|l| l.contains(message)).collect();
            assert_eq!(logged.len(), 1, "{message}: {lines:?}");
            for part in [id, who, "shop"] {
                assert!(logged[0].contains(part), "{part}: {}", logged[0]);
            }
        }
    }

    // V3
    #[tokio::test]
    async fn access_token_name_and_person_are_checked() {
        let (service, _) = fixture().await;
        let long = "n".repeat(64);
        for name in ["n", long.as_str()] {
            create(&service, ANA, name, None).await.expect("accepted");
        }
        let too_long = "n".repeat(65);
        for name in ["", too_long.as_str(), "a\nb"] {
            let refused = create(&service, ANA, name, None).await;
            assert_eq!(
                refused.expect_err("refused").code(),
                Code::InvalidArgument,
                "{name:?}"
            );
        }
        for person in ["service:x", "ana", "user:", ""] {
            let refused = create(&service, person, "agent", None).await;
            assert_eq!(
                refused.expect_err("refused").code(),
                Code::InvalidArgument,
                "{person:?}"
            );
        }
    }

    /// Lets a test watch and hold the inserts of the store behind it.
    struct Probe {
        inner: Arc<SqlJobSpecStore>,
        inserting: AtomicUsize,
        most_at_once: AtomicUsize,
        /// When set, an insert reports `entered` and waits for `release`.
        hold: bool,
        entered: Notify,
        release: Notify,
    }

    impl Probe {
        fn new(inner: Arc<SqlJobSpecStore>, hold: bool) -> Arc<Self> {
            Arc::new(Self {
                inner,
                inserting: AtomicUsize::new(0),
                most_at_once: AtomicUsize::new(0),
                hold,
                entered: Notify::new(),
                release: Notify::new(),
            })
        }
    }

    #[async_trait]
    impl AccessTokenStore for Probe {
        async fn insert_access_token(
            &self,
            row: AccessTokenRow,
            limit: u32,
        ) -> Result<bool, CredentialError> {
            let now = self.inserting.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_at_once.fetch_max(now, Ordering::SeqCst);
            if self.hold {
                self.entered.notify_one();
                self.release.notified().await;
            }
            tokio::task::yield_now().await;
            let inserted = self.inner.insert_access_token(row, limit).await;
            tokio::task::yield_now().await;
            self.inserting.fetch_sub(1, Ordering::SeqCst);
            inserted
        }

        async fn access_token(&self, id: Uuid) -> Result<Option<AccessTokenRow>, CredentialError> {
            self.inner.access_token(id).await
        }

        async fn access_tokens(
            &self,
            person: &str,
        ) -> Result<Vec<AccessTokenRow>, CredentialError> {
            self.inner.access_tokens(person).await
        }

        async fn delete_access_token(
            &self,
            id: Uuid,
            person: Option<&str>,
        ) -> Result<bool, CredentialError> {
            self.inner.delete_access_token(id, person).await
        }
    }

    // V4
    #[tokio::test]
    async fn access_token_limit_holds_under_concurrent_creates() {
        let sql = catalog().await;
        let probe = Probe::new(Arc::clone(&sql), false);
        let service = Arc::new(AccessTokenService::new(
            Arc::clone(&probe) as Arc<dyn AccessTokenStore>
        ));

        let calls: Vec<_> = (0..40)
            .map(|_| {
                let service = Arc::clone(&service);
                tokio::spawn(async move { create(&service, ANA, "agent", None).await })
            })
            .collect();
        let mut created = 0;
        let mut refused = 0;
        for call in calls {
            match call.await.expect("joins") {
                Ok(_) => created += 1,
                Err(status) => {
                    assert_eq!(status.code(), Code::ResourceExhausted);
                    refused += 1;
                }
            }
        }
        assert_eq!((created, refused), (20, 20));
        assert_eq!(sql.access_tokens(ANA).await.expect("rows").len(), 20);
        assert_eq!(probe.most_at_once.load(Ordering::SeqCst), 1);

        // Another person's 19 live rows and one expired row leave one free place.
        for n in 0..20 {
            let expires_at = if n == 0 { 1 } else { i64::MAX };
            assert!(
                sql.insert_access_token(row(BO, expires_at), 20)
                    .await
                    .expect("seeded")
            );
        }
        create(&service, BO, "agent", None)
            .await
            .expect("the expired row frees its place");
        let full = create(&service, BO, "agent", None).await;
        assert_eq!(full.expect_err("full").code(), Code::ResourceExhausted);
    }

    // V5
    #[tokio::test]
    async fn access_token_create_finishes_when_its_caller_disconnects() {
        let sql = catalog().await;
        let probe = Probe::new(Arc::clone(&sql), true);
        let service = AccessTokenService::new(Arc::clone(&probe) as Arc<dyn AccessTokenStore>);

        tokio::select! {
            _ = create(&service, ANA, "agent", None) => panic!("the insert is held"),
            () = probe.entered.notified() => {}
        }
        probe.release.notify_one();

        tokio::time::timeout(Duration::from_secs(5), async {
            while sql.access_tokens(ANA).await.expect("rows").is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the row appears");
    }

    // V6
    #[tokio::test]
    async fn access_token_list_and_revoke_keep_to_one_person() {
        let (service, _) = fixture().await;
        create(&service, ANA, "hers", None).await.expect("created");
        let his = create(&service, BO, "his", None)
            .await
            .expect("created")
            .info
            .expect("info");

        let names: Vec<_> = listed(&service, ANA)
            .await
            .into_iter()
            .map(|token| token.name)
            .collect();
        assert_eq!(names, ["hers"]);

        assert!(!revoke(&service, &his.id, Some(ANA)).await);
        assert_eq!(listed(&service, BO).await.len(), 1);
        assert!(revoke(&service, &his.id, None).await);
        assert!(!revoke(&service, &his.id, None).await);
        assert!(listed(&service, BO).await.is_empty());

        let gone = service
            .get_access_token(call(GetAccessTokenRequest { id: his.id }))
            .await;
        assert_eq!(gone.expect_err("revoked").code(), Code::NotFound);
    }

    fn sealer() -> Arc<Sealer> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("stair-access-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(
            dir.join("credential-key"),
            "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=",
        )
        .expect("key file");
        let sealer = Sealer::from_secrets(&SecretSource::with_root(&dir)).expect("key");
        let _ = std::fs::remove_dir_all(&dir);
        Arc::new(sealer)
    }

    // V7
    #[tokio::test]
    async fn access_token_rows_never_join_the_token_hash_list() {
        let sql = catalog().await;
        for _ in 0..1_000 {
            sql.insert_access_token(row(ANA, i64::MAX), 1_000)
                .await
                .expect("seeded");
        }
        sql.insert_service_token(
            ServiceTokenRow {
                id: Uuid::new_v4(),
                org: None,
                name: "ops".to_owned(),
                hash: [3; 32],
                role: None,
                kind: TokenKind::Service,
                key_id: None,
            },
            None,
        )
        .await
        .expect("service token");
        let service = CredentialService::new(
            Arc::clone(&sql) as Arc<dyn CredentialStore>,
            sealer(),
            Arc::new(WorkerRegistry::new(Duration::from_secs(15))),
            OrgSetWriter::channel().1,
            None,
        );

        let hashes = service
            .list_token_hashes(call(ListTokenHashesRequest { after: None }))
            .await
            .expect("list")
            .into_inner();

        assert_eq!(hashes.service.len(), 1);
        assert_eq!(sql.access_tokens(ANA).await.expect("rows").len(), 1_000);
    }

    /// The codes of the four calls, in the order create, list, revoke, get.
    async fn four_codes(service: &StairControlService, kind: CallerKind) -> [Option<Code>; 4] {
        let id = Uuid::new_v4().to_string();
        let create = service
            .create_access_token(call_as(kind, create_request(ANA, "agent", None)))
            .await;
        let list = service
            .list_access_tokens(call_as(
                kind,
                ListAccessTokensRequest {
                    person: ANA.to_owned(),
                },
            ))
            .await;
        let revoke = service
            .revoke_access_token(call_as(
                kind,
                RevokeAccessTokenRequest {
                    id: id.clone(),
                    person: None,
                    by: ANA.to_owned(),
                },
            ))
            .await;
        let get = service
            .get_access_token(call_as(kind, GetAccessTokenRequest { id }))
            .await;
        [
            create.err().map(|s| s.code()),
            list.err().map(|s| s.code()),
            revoke.err().map(|s| s.code()),
            get.err().map(|s| s.code()),
        ]
    }

    // V8
    #[tokio::test]
    async fn access_token_calls_are_the_table_apis_and_need_a_store() {
        let sql = catalog().await;
        let (events, _events) = WorkerEvents::channel();
        let (commands, _commands) = command::mailbox(8);
        let control = StairControlService::new(
            Arc::new(WorkerRegistry::new(Duration::from_secs(15))),
            events,
            Duration::from_secs(5),
            AdmissionGate::new(Arc::clone(&sql) as Arc<dyn JobSpecStore>, commands, 1),
        );
        assert_eq!(
            four_codes(&control, CallerKind::TableApi).await,
            [Some(Code::FailedPrecondition); 4]
        );

        let store = Arc::clone(&sql) as Arc<dyn AccessTokenStore>;
        let control = control.with_access_tokens(AccessTokenService::new(store));
        assert_eq!(
            four_codes(&control, CallerKind::Worker).await,
            [Some(Code::PermissionDenied); 4]
        );
        assert_eq!(
            four_codes(&control, CallerKind::TableApi).await,
            [None, None, None, Some(Code::NotFound)]
        );
    }
}
