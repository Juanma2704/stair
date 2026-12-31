// SPDX-License-Identifier: Apache-2.0
//! The Lake front (P13.13 D4, PD5, PD6): a Postgres server from which `postgres_fdw` in a
//! project's database reads the project's Lake tables. The user is the project's id and the
//! password its query token. It takes TLS only, and checks the password with SCRAM bound to a
//! certificate made when the front starts, so a proxy that ends TLS in between cannot sign in.
//! A cancel request is taken with TLS and without (D8).

mod session;
mod text;

use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::channel::oneshot;
use futures::{Sink, SinkExt as _, stream};
use pgwire::api::auth::sasl::SASLAuthStartupHandler;
use pgwire::api::auth::sasl::scram::{SCRAM_ITERATIONS, ScramAuth, gen_salted_password};
use pgwire::api::auth::{
    AuthSource, DefaultServerParameterProvider, LoginInfo, Password, StartupHandler,
};
use pgwire::api::cancel::{CancelHandler, DefaultCancelHandler};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{
    ExtendedQueryHandler, SimpleQueryHandler, send_execution_response, send_query_response,
    send_ready_for_query,
};
use pgwire::api::results::{
    DescribePortalResponse, DescribeStatementResponse, FieldInfo, QueryResponse, Response, Tag,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::PortalStore;
use pgwire::api::{
    ClientInfo, ClientPortalStore, ConnectionHandle, ConnectionManager, ErrorHandler,
    METADATA_USER, PgWireConnectionState, PgWireServerHandlers, RandomPidSecretKeyGenerator, Type,
};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;
use pgwire::messages::extendedquery::Execute;
use pgwire::messages::response::EmptyQueryResponse;
use pgwire::messages::simplequery::Query;
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};
use pgwire::tokio::tokio_rustls::rustls;
use pgwire::tokio::{TlsAcceptor, process_socket};
use stair_bridge::Secret;
use stair_control::CredentialClient;
use stair_control::pb::control::GetQueryTokenRequest;
use stair_table::{
    AnswerMemory, AnswerRoom, FrontError, FrontQuery, FrontRefusal, OrgId, TableError, TableService,
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use self::session::{Command, Reply, Session};
use self::text::Rows;
use crate::Controller;

/// `postgres_fdw` sends other commands to a server older than 15.
const SERVER_VERSION: &str = "16.6";
const SALT_BYTES: usize = 16;
const ACCEPT_RETRY: Duration = Duration::from_millis(100);

/// Why the front does not answer, as Postgres says it: an SQLSTATE and a text.
#[derive(Debug)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
}

impl Refusal {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// What a cursor's query gave.
pub struct Answer {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
    /// The whole query, where `batches` holds its first rows only and there may be more (D4).
    pub rest: Option<FrontQuery>,
}

/// What runs the query of a cursor. What an answer holds is counted in its `room`.
#[async_trait]
pub trait FrontEngine: Send + Sync + 'static {
    /// Answers `query` over the Lake tables of `org`, with the text of its parameters.
    async fn answer(
        &self,
        org: &OrgId,
        query: &str,
        params: &[Option<String>],
        room: &AnswerRoom,
    ) -> Result<Answer, Refusal>;

    /// The whole of `rest`, for a cursor that is read past its first rows.
    async fn whole(
        &self,
        org: &OrgId,
        rest: &FrontQuery,
        room: &AnswerRoom,
    ) -> Result<Vec<RecordBatch>, Refusal>;
}

impl From<FrontError> for Refusal {
    fn from(error: FrontError) -> Self {
        match error {
            FrontError::Refused(refused @ FrontRefusal::UnknownTable(_)) => {
                Self::new("42P01", refused.to_string())
            }
            FrontError::Refused(refused) => Self::new("0A000", refused.to_string()),
            FrontError::TooLarge(limit) => Self::new(
                "53200",
                format!(
                    "stair holds at most {limit}. Filter the Lake table, select fewer columns \
                     or count in the query, or run it again when other queries have ended."
                ),
            ),
            FrontError::Busy => Self::new(
                "53300",
                "stair runs as many Lake queries of this project as it may; try again",
            ),
            // The worker knows no Iceberg table for a label until its first rows are there.
            FrontError::Table(TableError::NotFound) => Self::new(
                "42P01",
                "a Lake table of this query has no data in the Lake yet",
            ),
            FrontError::Table(error) => {
                tracing::warn!(%error, "the Lake front could not read");
                Self::new("58000", "stair could not read the Lake; try again")
            }
        }
    }
}

#[async_trait]
impl FrontEngine for TableService {
    async fn answer(
        &self,
        org: &OrgId,
        query: &str,
        params: &[Option<String>],
        room: &AnswerRoom,
    ) -> Result<Answer, Refusal> {
        let answer = self.front(org, query, params, room).await?;
        Ok(Answer {
            schema: text::schema(&answer.types),
            batches: answer.batches,
            rest: answer.rest,
        })
    }

    async fn whole(
        &self,
        org: &OrgId,
        rest: &FrontQuery,
        room: &AnswerRoom,
    ) -> Result<Vec<RecordBatch>, Refusal> {
        Ok(self.front_run(org, rest, room).await?)
    }
}

/// The query tokens the front checks a password against. `None` when a project has none or it
/// cannot be fetched.
#[async_trait]
pub trait FrontTokens: Send + Sync + 'static {
    /// The token the Table API holds for its own reads.
    async fn held(&self, org: &OrgId) -> Option<Secret<String>>;
    /// The token the controller has now.
    async fn current(&self, org: &OrgId) -> Option<Secret<String>>;
}

/// The tokens of the controller: the held one from the client's cache.
pub struct ControllerTokens {
    credentials: CredentialClient,
    controller: Controller,
}

impl ControllerTokens {
    #[must_use]
    pub fn new(credentials: CredentialClient, controller: Controller) -> Self {
        Self {
            credentials,
            controller,
        }
    }
}

#[async_trait]
impl FrontTokens for ControllerTokens {
    async fn held(&self, org: &OrgId) -> Option<Secret<String>> {
        match self.credentials.query_token(org.as_str()).await {
            Ok(token) => Some(Secret::new(token.expose().to_owned())),
            Err(error) => {
                tracing::warn!(org = org.as_str(), %error, "no query token for the Lake front");
                None
            }
        }
    }

    async fn current(&self, org: &OrgId) -> Option<Secret<String>> {
        let request = GetQueryTokenRequest {
            org_id: org.as_str().to_owned(),
        };
        match self.controller.clone().get_query_token(request).await {
            Ok(reply) => Some(Secret::new(reply.into_inner().token)),
            Err(status) => {
                tracing::warn!(org = org.as_str(), code = ?status.code(), "no query token from the controller");
                None
            }
        }
    }
}

/// Why the front did not start.
#[derive(Debug, thiserror::Error)]
pub enum LakeFrontError {
    #[error("Lake front certificate: {0}")]
    Certificate(#[from] rcgen::Error),
    #[error("Lake front TLS: {0}")]
    Tls(#[from] rustls::Error),
    #[error("Lake front channel binding: {0}")]
    Binding(#[from] PgWireError),
}

/// A token the controller gave after a failed check, and the held one it replaces.
struct Replaced {
    held: Secret<String>,
    current: Secret<String>,
}

struct Front {
    engine: Arc<dyn FrontEngine>,
    tokens: Arc<dyn FrontTokens>,
    /// Until the Table API's own held token is no longer the replaced one.
    replaced: Mutex<HashMap<OrgId, Replaced>>,
    /// What the answers of all connections hold.
    memory: AnswerMemory,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Front {
    /// The token a password of `org` is checked against.
    async fn token(&self, org: &OrgId) -> Option<Secret<String>> {
        let held = self.tokens.held(org).await?;
        match locked(&self.replaced).get(org) {
            Some(replaced) if replaced.held.expose() == held.expose() => {
                Some(replaced.current.clone())
            }
            _ => Some(held),
        }
    }

    /// After a failed check: a `rekey` may have replaced the token, so the next connection
    /// is checked against the controller's.
    async fn fetch_again(&self, org: &OrgId) {
        let Some(held) = self.tokens.held(org).await else {
            return;
        };
        let Some(current) = self.tokens.current(org).await else {
            return;
        };
        let mut replaced = locked(&self.replaced);
        if held.expose() == current.expose() {
            replaced.remove(org);
        } else {
            replaced.insert(org.clone(), Replaced { held, current });
        }
    }
}

struct FrontPassword(Arc<Front>);

impl Debug for FrontPassword {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FrontPassword")
    }
}

#[async_trait]
impl AuthSource for FrontPassword {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<Password> {
        let user = login.user().unwrap_or_default();
        let random = || {
            let mut bytes = [0u8; SALT_BYTES];
            aws_lc_rs::rand::fill(&mut bytes)
                .map_err(|_| PgWireError::InvalidPassword(user.to_owned()))?;
            Ok::<_, PgWireError>(bytes)
        };
        let salt = random()?;
        let salted = match self.0.token(&OrgId::new(user)).await {
            Some(token) => gen_salted_password(token.expose(), &salt, SCRAM_ITERATIONS),
            // A user without a token fails at the same point as a wrong password.
            None => random()?.to_vec(),
        };
        Ok(Password::new(Some(salt.to_vec()), salted))
    }
}

/// One connection. `org` is set only by a finished, checked sign-in.
struct Connection {
    front: Arc<Front>,
    org: OnceLock<OrgId>,
    session: Mutex<Session>,
    parser: Arc<CommandParser>,
}

fn error(severity: &str, code: &str, message: String) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        severity.to_owned(),
        code.to_owned(),
        message,
    )))
}

fn refused(refusal: Refusal) -> PgWireError {
    error("ERROR", refusal.code, refusal.message)
}

fn binary_refused() -> PgWireError {
    refused(Refusal::new(
        "0A000",
        "the Lake front takes and gives text only",
    ))
}

fn rows_response(fields: Arc<Vec<FieldInfo>>, rows: Vec<DataRow>) -> QueryResponse {
    let mut response = QueryResponse::new(fields, stream::iter(rows.into_iter().map(Ok)));
    response.set_command_tag("FETCH");
    response
}

impl Connection {
    fn session(&self) -> MutexGuard<'_, Session> {
        locked(&self.session)
    }

    fn org(&self) -> PgWireResult<&OrgId> {
        self.org
            .get()
            .ok_or_else(|| error("FATAL", "28000", "not signed in".to_owned()))
    }

    async fn run(&self, command: &Command, params: &[Option<String>]) -> PgWireResult<Reply> {
        let org = self.org()?;
        if let Command::Fetch { count, cursor } = command {
            let rest = {
                let session = self.session();
                session.admit(command).map_err(refused)?;
                session.rest_for(cursor, *count)
            };
            if let Some(rest) = rest {
                let room = self.front.memory.room();
                let whole = self.front.engine.whole(org, &rest, &room).await;
                let whole = whole.map_err(refused)?;
                self.session()
                    .complete(cursor, whole, room)
                    .map_err(refused)?;
            }
        }
        let Command::Declare { cursor, query } = command else {
            return self.session().run(command).map_err(refused);
        };
        {
            let session = self.session();
            session.admit(command).map_err(refused)?;
            session.can_declare(cursor).map_err(refused)?;
        }
        let room = self.front.memory.room();
        let answer = self
            .front
            .engine
            .answer(org, query, params, &room)
            .await
            .map_err(refused)?;
        let rows = Rows::new(answer, room).map_err(refused)?;
        self.session().declare(cursor.clone(), rows);
        Ok(Reply::Tag("DECLARE CURSOR"))
    }

    /// The columns a `FETCH` returns; no other command returns rows.
    fn columns(&self, command: &Command) -> PgWireResult<Vec<FieldInfo>> {
        self.org()?;
        let Command::Fetch { cursor, .. } = command else {
            return Ok(Vec::new());
        };
        let session = self.session();
        let rows = session.cursor(cursor).map_err(refused)?;
        Ok(rows.fields().as_ref().clone())
    }

    /// `cancel` drops the command that runs, and with it the worker's query.
    async fn run_query<C>(
        &self,
        client: &mut C,
        query: &str,
        mut cancel: oneshot::Receiver<()>,
    ) -> PgWireResult<()>
    where
        C: Sink<PgWireBackendMessage> + Unpin + Send,
        C::Error: Debug,
        PgWireError: From<C::Error>,
    {
        let commands = session::commands(query).map_err(refused)?;
        if commands.is_empty() {
            client
                .feed(PgWireBackendMessage::EmptyQueryResponse(
                    EmptyQueryResponse::new(),
                ))
                .await?;
        }
        for command in &commands {
            let reply = tokio::select! {
                reply = self.run(command, &[]) => reply?,
                Ok(()) = &mut cancel => return Err(PgWireError::QueryCanceled),
            };
            match reply {
                Reply::Tag(tag) => send_execution_response(client, Tag::new(tag)).await?,
                Reply::Rows(fields, rows) => {
                    send_query_response(client, rows_response(fields, rows), true).await?;
                }
            }
        }
        Ok(())
    }
}

#[async_trait]
impl SimpleQueryHandler for Connection {
    // pgwire's own loop keeps a failed transaction failed after `ROLLBACK TO SAVEPOINT`, so
    // the status comes from the session.
    async fn on_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.org()?;
        // The sign-in registered it. `pgwire` asks it itself in the extended protocol.
        let handle = client.session_extensions().get::<Arc<ConnectionHandle>>();
        let handle = handle.ok_or_else(|| error("FATAL", "XX000", "no cancel key".to_owned()))?;
        let cancel = handle.start_query().await;
        client.set_state(PgWireConnectionState::QueryInProgress);
        let done = self.run_query(client, &query.query, cancel).await;
        if done.is_err() {
            self.session().fail();
        }
        let status = self.session().status();
        client.set_transaction_status(status);
        done?;
        client.set_state(PgWireConnectionState::ReadyForQuery);
        send_ready_for_query(client, status).await
    }

    async fn do_query<C>(&self, _client: &mut C, _query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        Err(refused(Refusal::new("XX000", "on_query answers queries")))
    }
}

struct CommandParser;

#[async_trait]
impl QueryParser for CommandParser {
    type Statement = Arc<Command>;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let mut commands = session::commands(sql).map_err(refused)?;
        if commands.len() > 1 {
            return Err(refused(Refusal::new(
                "42601",
                "cannot insert multiple commands into a prepared statement",
            )));
        }
        Ok(commands.pop().map(Arc::new))
    }

    fn get_parameter_types(&self, _stmt: &Self::Statement) -> PgWireResult<Vec<Type>> {
        Ok(Vec::new())
    }

    fn get_result_schema(
        &self,
        _stmt: &Self::Statement,
        _column_format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        // A cursor's columns are the connection's, not the statement's: see `do_describe_*`.
        Ok(Vec::new())
    }
}

#[async_trait]
impl ExtendedQueryHandler for Connection {
    type Statement = Arc<Command>;
    type QueryParser = CommandParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::clone(&self.parser)
    }

    async fn on_execute<C>(&self, client: &mut C, message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self._on_execute(client, message).await?;
        let status = self.session().status();
        client.set_transaction_status(status);
        Ok(())
    }

    async fn do_query<C>(
        &self,
        _client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let params = portal
            .parameters
            .iter()
            .enumerate()
            .map(|(i, value)| match value {
                Some(_) if portal.parameter_format.is_binary(i) => Err(binary_refused()),
                Some(value) => String::from_utf8(value.to_vec())
                    .map(Some)
                    .map_err(|_| refused(Refusal::new("22021", "a parameter is not UTF-8"))),
                None => Ok(None),
            })
            .collect::<PgWireResult<Vec<_>>>()?;
        match self.run(&portal.statement.statement, &params).await? {
            Reply::Tag(tag) => Ok(Response::Execution(Tag::new(tag))),
            Reply::Rows(fields, rows) => {
                if (0..fields.len()).any(|i| portal.result_column_format.is_binary(i)) {
                    return Err(binary_refused());
                }
                Ok(Response::Query(rows_response(fields, rows)))
            }
        }
    }

    async fn do_describe_statement<C>(
        &self,
        _client: &mut C,
        target: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let params = target
            .parameter_types
            .iter()
            .map(|given| given.clone().unwrap_or(Type::UNKNOWN))
            .collect();
        let columns = self.columns(&target.statement)?;
        Ok(DescribeStatementResponse::new(params, columns))
    }

    async fn do_describe_portal<C>(
        &self,
        _client: &mut C,
        target: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let columns = self.columns(&target.statement.statement)?;
        Ok(DescribePortalResponse::new(columns))
    }
}

impl ErrorHandler for Connection {
    // Every error passes here, those of pgwire's own message handling included.
    fn on_error<C>(&self, _client: &C, _error: &mut PgWireError)
    where
        C: ClientInfo,
    {
        self.session().fail();
    }
}

/// SCRAM over TLS. Every error of a sign-in is FATAL, because pgwire takes a connection with a
/// lesser one as ready for queries.
struct Startup {
    connection: Arc<Connection>,
    scram: SASLAuthStartupHandler<DefaultServerParameterProvider>,
}

#[async_trait]
impl StartupHandler for Startup {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if !client.is_secure() {
            let message = "the Lake front takes TLS only".to_owned();
            return Err(error("FATAL", "28000", message));
        }
        let user = client.metadata().get(METADATA_USER).cloned();
        let done = self.scram.on_startup(client, message).await;
        let user = user.or_else(|| client.metadata().get(METADATA_USER).cloned());
        let front = &self.connection.front;
        match (done, user) {
            (Ok(()), Some(user))
                if matches!(client.state(), PgWireConnectionState::ReadyForQuery) =>
            {
                // Set once: a connection signs in once.
                let _ = self.connection.org.set(OrgId::new(user));
                Ok(())
            }
            (Err(refusal @ PgWireError::InvalidPassword(_)), Some(user)) => {
                front.fetch_again(&OrgId::new(user)).await;
                Err(refusal)
            }
            (done, _) => done,
        }
    }
}

struct Handlers {
    connection: Arc<Connection>,
    startup: Arc<Startup>,
    cancel: Arc<DefaultCancelHandler>,
}

impl PgWireServerHandlers for Handlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        Arc::clone(&self.connection)
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        Arc::clone(&self.connection)
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        Arc::clone(&self.startup)
    }

    fn error_handler(&self) -> Arc<impl ErrorHandler> {
        Arc::clone(&self.connection)
    }

    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        Arc::clone(&self.cancel)
    }
}

/// The front, with its certificate made.
pub struct LakeFront {
    front: Arc<Front>,
    tls: TlsAcceptor,
    scram: ScramAuth,
    parameters: Arc<DefaultServerParameterProvider>,
    /// The signed-in connections, by the key that a cancel request names.
    cancels: Arc<ConnectionManager>,
    keys: Arc<RandomPidSecretKeyGenerator>,
}

impl LakeFront {
    /// Makes the certificate the front shows. The client checks no signature on it:
    /// `channel_binding=require` proves that both ends know the password over this connection.
    ///
    /// # Errors
    ///
    /// [`LakeFrontError`] when the certificate or the TLS setup cannot be made.
    pub fn new(
        engine: Arc<dyn FrontEngine>,
        tokens: Arc<dyn FrontTokens>,
    ) -> Result<Self, LakeFrontError> {
        let made = rcgen::generate_simple_self_signed(vec!["stair-lake-front".to_owned()])?;
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(made.signing_key.serialize_der());
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(vec![made.cert.der().clone()], key.into())?;
        let front = Arc::new(Front {
            engine,
            tokens,
            replaced: Mutex::default(),
            memory: AnswerMemory::default(),
        });
        let mut scram = ScramAuth::new(Arc::new(FrontPassword(Arc::clone(&front))));
        scram.configure_certificate(made.cert.pem().as_bytes())?;
        let mut parameters = DefaultServerParameterProvider::default();
        SERVER_VERSION.clone_into(&mut parameters.server_version);
        Ok(Self {
            front,
            tls: TlsAcceptor::from(Arc::new(config)),
            scram,
            parameters: Arc::new(parameters),
            cancels: Arc::default(),
            keys: Arc::default(),
        })
    }

    fn handlers(&self) -> Handlers {
        let connection = Arc::new(Connection {
            front: Arc::clone(&self.front),
            org: OnceLock::new(),
            session: Mutex::default(),
            parser: Arc::new(CommandParser),
        });
        let scram = SASLAuthStartupHandler::new(Arc::clone(&self.parameters))
            .with_scram(self.scram.clone())
            .with_connection_manager(Arc::clone(&self.cancels))
            .with_pid_secret_key_generator(Arc::clone(&self.keys) as _);
        Handlers {
            startup: Arc::new(Startup {
                connection: Arc::clone(&connection),
                scram,
            }),
            connection,
            cancel: Arc::new(DefaultCancelHandler::new(Arc::clone(&self.cancels))),
        }
    }

    /// Takes connections until `shutdown`, which ends the open ones too.
    pub async fn serve(self, listener: TcpListener, shutdown: CancellationToken) {
        loop {
            let accepted = tokio::select! {
                () = shutdown.cancelled() => return,
                accepted = listener.accept() => accepted,
            };
            let socket = match accepted {
                Ok((socket, _)) => socket,
                Err(error) => {
                    tracing::warn!(%error, "Lake front accept failed");
                    tokio::time::sleep(ACCEPT_RETRY).await;
                    continue;
                }
            };
            let connection = process_socket(socket, Some(self.tls.clone()), self.handlers());
            let shutdown = shutdown.clone();
            tokio::spawn(async move {
                if let Some(Err(error)) = shutdown.run_until_cancelled(connection).await {
                    tracing::debug!(%error, "Lake front connection ended");
                }
            });
        }
    }
}
