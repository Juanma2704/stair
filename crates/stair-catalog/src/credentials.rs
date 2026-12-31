// SPDX-License-Identifier: Apache-2.0
//! Sealed role passwords, sealed query tokens and service-token hashes (P12.44 § 1.4), and the
//! sealed password of each org's app database login (P13.13 PD9).
//! The catalog stores bytes it cannot open. Written through the fenced authority
//! transaction, as `org_document` is.

use async_trait::async_trait;
use uuid::Uuid;

use crate::db::tx::StoreError;
use crate::db::{Arg, Mode, Transition, Tx};
use crate::sql_store::SqlJobSpecStore;
use crate::{BackendError, OrgId};

const INSERT_ROLE: &str = "INSERT INTO org_role (role, org, kind, sealed, verifier, key_id) \
     VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (role) DO NOTHING";
const SELECT_ROLE: &str =
    "SELECT role, org, kind, sealed, verifier, key_id FROM org_role WHERE role = $1";
const ALL_ROLES: &str =
    "SELECT role, org, kind, sealed, verifier, key_id FROM org_role ORDER BY role";
const REPLACE_ROLE: &str =
    "UPDATE org_role SET sealed = $2, verifier = $3, key_id = $4 WHERE role = $1";
const DELETE_ROLE: &str = "DELETE FROM org_role WHERE role = $1";
const DELETE_ORG_ROLES: &str = "DELETE FROM org_role WHERE org = $1";
const INSERT_QUERY_TOKEN: &str = "INSERT INTO org_query_token (org, sealed, key_id, hash) \
     VALUES ($1, $2, $3, $4) ON CONFLICT (org) DO NOTHING";
const SELECT_QUERY_TOKEN: &str =
    "SELECT org, sealed, key_id, hash FROM org_query_token WHERE org = $1";
const REPLACE_QUERY_TOKEN: &str =
    "UPDATE org_query_token SET sealed = $2, key_id = $3, hash = $4 WHERE org = $1";
const ALL_QUERY_TOKENS: &str = "SELECT org, sealed, key_id, hash FROM org_query_token ORDER BY org";
const DELETE_ORG_QUERY_TOKEN: &str = "DELETE FROM org_query_token WHERE org = $1";
const PUT_DATABASE_LOGIN: &str = "INSERT INTO org_database_login (org, sealed, key_id) \
     VALUES ($1, $2, $3) ON CONFLICT (org) DO UPDATE SET sealed = excluded.sealed, key_id = excluded.key_id";
const SELECT_DATABASE_LOGIN: &str =
    "SELECT org, sealed, key_id FROM org_database_login WHERE org = $1";
const DELETE_DATABASE_LOGIN: &str = "DELETE FROM org_database_login WHERE org = $1";
const INSERT_SERVICE_TOKEN: &str = "INSERT INTO service_token \
     (id, org, name, hash, role, kind, key_id) VALUES ($1, $2, $3, $4, $5, $6, $7)";
const COUNT_KEY_TOKENS: &str = "SELECT COUNT(*) FROM service_token WHERE key_id = $1";
const GLOBAL_SERVICE_TOKENS: &str = "SELECT id, org, name, hash, role, kind, key_id \
     FROM service_token WHERE org IS NULL ORDER BY id";
const ORG_SERVICE_TOKENS: &str = "SELECT id, org, name, hash, role, kind, key_id \
     FROM service_token WHERE org = $1 ORDER BY id";
const SERVICE_TOKENS_AFTER: &str = "SELECT id, org, name, hash, role, kind, key_id \
     FROM service_token WHERE id > $1 ORDER BY id LIMIT $2";
/// The column default; a global token stores it and reads no role (PD21).
const DEFAULT_SERVICE_ROLE: &str = "reader";
const DELETE_SERVICE_TOKEN: &str = "DELETE FROM service_token WHERE id = $1";
const DELETE_ORG_SERVICE_TOKENS: &str = "DELETE FROM service_token WHERE org = $1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoleKind {
    Writer,
    TableApi,
    Egress,
    Relay,
}

impl RoleKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Writer => "writer",
            Self::TableApi => "table_api",
            Self::Egress => "egress",
            Self::Relay => "relay",
        }
    }

    fn parse(text: &str) -> Result<Self, StoreError> {
        match text {
            "writer" => Ok(Self::Writer),
            "table_api" => Ok(Self::TableApi),
            "egress" => Ok(Self::Egress),
            "relay" => Ok(Self::Relay),
            _ => Err(StoreError::Defect("unknown org_role kind")),
        }
    }
}

/// What a `service_token` row is (P19.3 PD12). Rows written before migration 0029 read as
/// `Service`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TokenKind {
    #[default]
    Service,
    Deploy,
}

impl TokenKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Service => "service",
            Self::Deploy => "deploy",
        }
    }

    fn parse(text: &str) -> Result<Self, StoreError> {
        match text {
            "service" => Ok(Self::Service),
            "deploy" => Ok(Self::Deploy),
            _ => Err(StoreError::Defect("unknown service_token kind")),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CredentialError {
    /// A newer owner holds the fence. Stop issuing writes.
    #[error("catalog fenced by a newer owner")]
    Fenced,
    /// The role name is held by a row of another org.
    #[error("role belongs to another org")]
    OrgMismatch,
    #[error("credential store failure")]
    Backend(#[source] BackendError),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoleRow {
    pub role: String,
    pub org: OrgId,
    pub kind: RoleKind,
    pub sealed: Vec<u8>,
    pub verifier: String,
    pub key_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryTokenRow {
    pub org: OrgId,
    pub sealed: Vec<u8>,
    pub key_id: String,
    pub hash: [u8; 32],
}

/// The password of an org's app database login.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabaseLoginRow {
    pub org: OrgId,
    pub sealed: Vec<u8>,
    pub key_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceTokenRow {
    pub id: Uuid,
    pub org: Option<OrgId>,
    pub name: String,
    pub hash: [u8; 32],
    /// `admin`, `writer` or `reader` for an org token; `None` for a global one (PD21).
    pub role: Option<String>,
    /// A service token or a deploy key (P19.3 PD12).
    pub kind: TokenKind,
    /// The API key this secret belongs to (P13.10 D5).
    pub key_id: Option<Uuid>,
}

#[async_trait]
pub trait CredentialStore: Send + Sync + 'static {
    /// Inserts only if no row has this role. Returns the row that holds the name, or
    /// `OrgMismatch` when that row belongs to another org.
    async fn insert_role(&self, row: RoleRow) -> Result<RoleRow, CredentialError>;
    async fn role(&self, role: &str) -> Result<Option<RoleRow>, CredentialError>;
    async fn all_roles(&self) -> Result<Vec<RoleRow>, CredentialError>;
    /// Replaces `sealed`, `verifier` and `key_id` of an existing row.
    async fn replace_role(&self, row: RoleRow) -> Result<(), CredentialError>;
    async fn delete_role(&self, role: &str) -> Result<(), CredentialError>;
    /// Deletes the org's role rows, its query-token row, its database-login row and its per-org
    /// service tokens.
    async fn delete_org(&self, org: &OrgId) -> Result<(), CredentialError>;
    /// Inserts only if the org has no row. Returns the row that holds the org.
    async fn insert_query_token(
        &self,
        row: QueryTokenRow,
    ) -> Result<QueryTokenRow, CredentialError>;
    /// Replaces `sealed`, `key_id` and `hash` of an existing row (re-key).
    async fn replace_query_token(&self, row: QueryTokenRow) -> Result<(), CredentialError>;
    async fn query_tokens(&self) -> Result<Vec<QueryTokenRow>, CredentialError>;
    /// Writes the org's database-login row, over the one it holds.
    async fn put_database_login(&self, row: DatabaseLoginRow) -> Result<(), CredentialError>;
    async fn database_login(
        &self,
        org: &OrgId,
    ) -> Result<Option<DatabaseLoginRow>, CredentialError>;
    async fn delete_database_login(&self, org: &OrgId) -> Result<(), CredentialError>;
    /// Inserts `row`. With `max_live`, locks its `key_id`, counts and inserts in one
    /// transaction; `false` when the bound is reached. No concurrent call passes the bound.
    async fn insert_service_token(
        &self,
        row: ServiceTokenRow,
        max_live: Option<u32>,
    ) -> Result<bool, CredentialError>;
    /// Up to `limit` rows of every org and of none, by id, after `after`.
    async fn service_tokens_after(
        &self,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<ServiceTokenRow>, CredentialError>;
    /// The tokens of `org`, or the deployment-wide ones for `None`.
    async fn service_tokens(
        &self,
        org: Option<&OrgId>,
    ) -> Result<Vec<ServiceTokenRow>, CredentialError>;
    /// `true` when a row was deleted.
    async fn delete_service_token(&self, id: Uuid) -> Result<bool, CredentialError>;
}

type RoleTuple = (String, String, String, Vec<u8>, String, String);
type TokenTuple = (String, Vec<u8>, String, Vec<u8>);
type ServiceTuple = (
    String,
    Option<String>,
    String,
    Vec<u8>,
    String,
    String,
    Option<String>,
);

fn role_row((role, org, kind, sealed, verifier, key_id): RoleTuple) -> Result<RoleRow, StoreError> {
    Ok(RoleRow {
        role,
        org: OrgId::new(org),
        kind: RoleKind::parse(&kind)?,
        sealed,
        verifier,
        key_id,
    })
}

pub(crate) fn hash_of(bytes: Vec<u8>) -> Result<[u8; 32], StoreError> {
    bytes
        .try_into()
        .map_err(|_| StoreError::Defect("stored token hash is not 32 bytes"))
}

fn token_row((org, sealed, key_id, hash): TokenTuple) -> Result<QueryTokenRow, StoreError> {
    Ok(QueryTokenRow {
        org: OrgId::new(org),
        sealed,
        key_id,
        hash: hash_of(hash)?,
    })
}

fn service_row(
    (id, org, name, hash, role, kind, key_id): ServiceTuple,
) -> Result<ServiceTokenRow, StoreError> {
    Ok(ServiceTokenRow {
        kind: TokenKind::parse(&kind)?,
        id: Uuid::parse_str(&id).map_err(|_| StoreError::Defect("stored service token id"))?,
        role: org.is_some().then_some(role),
        org: org.map(OrgId::new),
        name,
        hash: hash_of(hash)?,
        key_id: key_id
            .map(|id| Uuid::parse_str(&id))
            .transpose()
            .map_err(|_| StoreError::Defect("stored service token key id"))?,
    })
}

struct InsertRole(RoleRow);
struct ReadRole(String);
struct AllRoles;
struct ReplaceRole(RoleRow);
struct DeleteRole(String);
struct DeleteOrg(String);
struct InsertQueryToken(QueryTokenRow);
struct ReplaceQueryToken(QueryTokenRow);
struct AllQueryTokens;
struct PutDatabaseLogin(DatabaseLoginRow);
struct ReadDatabaseLogin(String);
struct DeleteDatabaseLogin(String);
struct InsertServiceToken {
    row: ServiceTokenRow,
    max_live: Option<u32>,
}
struct ListServiceTokens(Option<String>);
struct ServiceTokensAfter {
    after: String,
    limit: u32,
}
struct DeleteServiceToken(String);

async fn role_by_name(tx: &mut Tx<'_>, role: &str) -> Result<Option<RoleRow>, StoreError> {
    let row = tx.one::<RoleTuple>(SELECT_ROLE, &[Arg::Text(role)]).await?;
    row.map(role_row).transpose()
}

#[async_trait]
impl Transition for InsertRole {
    type Out = RoleRow;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = &self.0;
        let args = [
            Arg::Text(&row.role),
            Arg::Text(row.org.as_str()),
            Arg::Text(row.kind.as_str()),
            Arg::Bytes(&row.sealed),
            Arg::Text(&row.verifier),
            Arg::Text(&row.key_id),
        ];
        tx.exec(INSERT_ROLE, &args).await?;
        role_by_name(tx, &row.role)
            .await?
            .ok_or(StoreError::Defect("role row missing after insert"))
    }
}

#[async_trait]
impl Transition for ReadRole {
    type Out = Option<RoleRow>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        role_by_name(tx, &self.0).await
    }
}

#[async_trait]
impl Transition for AllRoles {
    type Out = Vec<RoleRow>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        tx.all::<RoleTuple>(ALL_ROLES, &[])
            .await?
            .into_iter()
            .map(role_row)
            .collect()
    }
}

#[async_trait]
impl Transition for ReplaceRole {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = &self.0;
        let args = [
            Arg::Text(&row.role),
            Arg::Bytes(&row.sealed),
            Arg::Text(&row.verifier),
            Arg::Text(&row.key_id),
        ];
        tx.exec(REPLACE_ROLE, &args).await?;
        Ok(())
    }
}

#[async_trait]
impl Transition for DeleteRole {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        tx.exec(DELETE_ROLE, &[Arg::Text(&self.0)]).await?;
        Ok(())
    }
}

#[async_trait]
impl Transition for DeleteOrg {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let org = [Arg::Text(&self.0)];
        for sql in [
            DELETE_ORG_ROLES,
            DELETE_ORG_QUERY_TOKEN,
            DELETE_DATABASE_LOGIN,
            DELETE_ORG_SERVICE_TOKENS,
        ] {
            tx.exec(sql, &org).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Transition for InsertQueryToken {
    type Out = QueryTokenRow;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = &self.0;
        let org = Arg::Text(row.org.as_str());
        let args = [
            org,
            Arg::Bytes(&row.sealed),
            Arg::Text(&row.key_id),
            Arg::Bytes(&row.hash),
        ];
        tx.exec(INSERT_QUERY_TOKEN, &args).await?;
        let held = tx.one::<TokenTuple>(SELECT_QUERY_TOKEN, &[org]).await?;
        held.map(token_row)
            .transpose()?
            .ok_or(StoreError::Defect("query token row missing after insert"))
    }
}

#[async_trait]
impl Transition for ReplaceQueryToken {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = &self.0;
        let args = [
            Arg::Text(row.org.as_str()),
            Arg::Bytes(&row.sealed),
            Arg::Text(&row.key_id),
            Arg::Bytes(&row.hash),
        ];
        tx.exec(REPLACE_QUERY_TOKEN, &args).await?;
        Ok(())
    }
}

#[async_trait]
impl Transition for AllQueryTokens {
    type Out = Vec<QueryTokenRow>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        tx.all::<TokenTuple>(ALL_QUERY_TOKENS, &[])
            .await?
            .into_iter()
            .map(token_row)
            .collect()
    }
}

#[async_trait]
impl Transition for PutDatabaseLogin {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = &self.0;
        let args = [
            Arg::Text(row.org.as_str()),
            Arg::Bytes(&row.sealed),
            Arg::Text(&row.key_id),
        ];
        tx.exec(PUT_DATABASE_LOGIN, &args).await?;
        Ok(())
    }
}

#[async_trait]
impl Transition for ReadDatabaseLogin {
    type Out = Option<DatabaseLoginRow>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = tx
            .one::<(String, Vec<u8>, String)>(SELECT_DATABASE_LOGIN, &[Arg::Text(&self.0)])
            .await?;
        Ok(row.map(|(org, sealed, key_id)| DatabaseLoginRow {
            org: OrgId::new(org),
            sealed,
            key_id,
        }))
    }
}

#[async_trait]
impl Transition for DeleteDatabaseLogin {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        tx.exec(DELETE_DATABASE_LOGIN, &[Arg::Text(&self.0)])
            .await?;
        Ok(())
    }
}

#[async_trait]
impl Transition for InsertServiceToken {
    type Out = bool;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = &self.row;
        let id = row.id.to_string();
        let key_id = row.key_id.map(|id| id.to_string());
        if let Some(max_live) = self.max_live {
            let key_id = key_id
                .as_deref()
                .ok_or(StoreError::Defect("a bounded service token has no key id"))?;
            tx.lock_key(key_id).await?;
            let live = tx
                .one::<(i64,)>(COUNT_KEY_TOKENS, &[Arg::Text(key_id)])
                .await?
                .ok_or(StoreError::Defect("count returned no row"))?;
            if live.0 >= i64::from(max_live) {
                return Ok(false);
            }
        }
        let args = [
            Arg::Text(&id),
            Arg::from(row.org.as_ref().map(OrgId::as_str)),
            Arg::Text(&row.name),
            Arg::Bytes(&row.hash),
            Arg::Text(row.role.as_deref().unwrap_or(DEFAULT_SERVICE_ROLE)),
            Arg::Text(row.kind.as_str()),
            Arg::from(key_id.as_deref()),
        ];
        tx.exec(INSERT_SERVICE_TOKEN, &args).await?;
        Ok(true)
    }
}

#[async_trait]
impl Transition for ServiceTokensAfter {
    type Out = Vec<ServiceTokenRow>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let args = [Arg::Text(&self.after), Arg::from(i64::from(self.limit))];
        tx.all::<ServiceTuple>(SERVICE_TOKENS_AFTER, &args)
            .await?
            .into_iter()
            .map(service_row)
            .collect()
    }
}

#[async_trait]
impl Transition for ListServiceTokens {
    type Out = Vec<ServiceTokenRow>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let rows = match &self.0 {
            Some(org) => {
                tx.all::<ServiceTuple>(ORG_SERVICE_TOKENS, &[Arg::Text(org)])
                    .await?
            }
            None => tx.all::<ServiceTuple>(GLOBAL_SERVICE_TOKENS, &[]).await?,
        };
        rows.into_iter().map(service_row).collect()
    }
}

#[async_trait]
impl Transition for DeleteServiceToken {
    type Out = bool;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        Ok(tx.exec(DELETE_SERVICE_TOKEN, &[Arg::Text(&self.0)]).await? > 0)
    }
}

pub(crate) fn answered<T>(result: Result<T, StoreError>) -> Result<T, CredentialError> {
    result.map_err(|error| match error {
        StoreError::Fenced => CredentialError::Fenced,
        other => CredentialError::Backend(BackendError::from_source(
            "credential transaction failed",
            other,
        )),
    })
}

#[async_trait]
impl CredentialStore for SqlJobSpecStore {
    async fn insert_role(&self, row: RoleRow) -> Result<RoleRow, CredentialError> {
        let org = row.org.clone();
        let held = answered(self.run_fenced(InsertRole(row)).await)?;
        if held.org == org {
            Ok(held)
        } else {
            Err(CredentialError::OrgMismatch)
        }
    }

    async fn role(&self, role: &str) -> Result<Option<RoleRow>, CredentialError> {
        answered(self.run_fenced(ReadRole(role.to_owned())).await)
    }

    async fn all_roles(&self) -> Result<Vec<RoleRow>, CredentialError> {
        answered(self.run_fenced(AllRoles).await)
    }

    async fn replace_role(&self, row: RoleRow) -> Result<(), CredentialError> {
        answered(self.run_fenced(ReplaceRole(row)).await)
    }

    async fn delete_role(&self, role: &str) -> Result<(), CredentialError> {
        answered(self.run_fenced(DeleteRole(role.to_owned())).await)
    }

    async fn delete_org(&self, org: &OrgId) -> Result<(), CredentialError> {
        answered(self.run_fenced(DeleteOrg(org.as_str().to_owned())).await)
    }

    async fn insert_query_token(
        &self,
        row: QueryTokenRow,
    ) -> Result<QueryTokenRow, CredentialError> {
        answered(self.run_fenced(InsertQueryToken(row)).await)
    }

    async fn replace_query_token(&self, row: QueryTokenRow) -> Result<(), CredentialError> {
        answered(self.run_fenced(ReplaceQueryToken(row)).await)
    }

    async fn query_tokens(&self) -> Result<Vec<QueryTokenRow>, CredentialError> {
        answered(self.run_fenced(AllQueryTokens).await)
    }

    async fn put_database_login(&self, row: DatabaseLoginRow) -> Result<(), CredentialError> {
        answered(self.run_fenced(PutDatabaseLogin(row)).await)
    }

    async fn database_login(
        &self,
        org: &OrgId,
    ) -> Result<Option<DatabaseLoginRow>, CredentialError> {
        answered(
            self.run_fenced(ReadDatabaseLogin(org.as_str().to_owned()))
                .await,
        )
    }

    async fn delete_database_login(&self, org: &OrgId) -> Result<(), CredentialError> {
        answered(
            self.run_fenced(DeleteDatabaseLogin(org.as_str().to_owned()))
                .await,
        )
    }

    async fn insert_service_token(
        &self,
        row: ServiceTokenRow,
        max_live: Option<u32>,
    ) -> Result<bool, CredentialError> {
        answered(self.run_fenced(InsertServiceToken { row, max_live }).await)
    }

    async fn service_tokens_after(
        &self,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<ServiceTokenRow>, CredentialError> {
        // Every id is a non-empty text, so the empty one is before all of them.
        let after = after.map(|id| id.to_string()).unwrap_or_default();
        answered(self.run_fenced(ServiceTokensAfter { after, limit }).await)
    }

    async fn service_tokens(
        &self,
        org: Option<&OrgId>,
    ) -> Result<Vec<ServiceTokenRow>, CredentialError> {
        let org = org.map(|org| org.as_str().to_owned());
        answered(self.run_fenced(ListServiceTokens(org)).await)
    }

    async fn delete_service_token(&self, id: Uuid) -> Result<bool, CredentialError> {
        answered(self.run_fenced(DeleteServiceToken(id.to_string())).await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CatalogStoreBackend;

    async fn store() -> SqlJobSpecStore {
        SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .unwrap()
    }

    fn role(name: &str, org: &str, kind: RoleKind, verifier: &str) -> RoleRow {
        RoleRow {
            role: name.to_owned(),
            org: OrgId::new(org),
            kind,
            sealed: vec![1, 2, 3],
            verifier: verifier.to_owned(),
            key_id: "k1".to_owned(),
        }
    }

    fn token(org: &str) -> QueryTokenRow {
        QueryTokenRow {
            org: OrgId::new(org),
            sealed: vec![9],
            key_id: "k1".to_owned(),
            hash: [7; 32],
        }
    }

    fn service(org: Option<&str>, name: &str) -> ServiceTokenRow {
        ServiceTokenRow {
            id: Uuid::new_v4(),
            org: org.map(OrgId::new),
            name: name.to_owned(),
            hash: [3; 32],
            role: org.map(|_| "reader".to_owned()),
            kind: TokenKind::Service,
            key_id: None,
        }
    }

    #[tokio::test]
    async fn credentials_insert_role_keeps_the_first_row_and_refuses_another_org() {
        let store = store().await;
        let first = role("stair_a_writer", "a", RoleKind::Writer, "v1");
        let second = role("stair_a_writer", "a", RoleKind::Writer, "v2");
        assert_eq!(store.insert_role(first.clone()).await.unwrap(), first);
        assert_eq!(store.insert_role(second).await.unwrap(), first);
        let other = role("stair_a_writer", "b", RoleKind::Writer, "v3");
        assert!(matches!(
            store.insert_role(other).await,
            Err(CredentialError::OrgMismatch)
        ));
        assert_eq!(store.role("stair_a_writer").await.unwrap(), Some(first));
    }

    #[tokio::test]
    async fn credentials_replace_role_swaps_secret_columns_only() {
        let store = store().await;
        store
            .insert_role(role("r", "a", RoleKind::Relay, "v1"))
            .await
            .unwrap();
        let mut next = role("r", "a", RoleKind::Relay, "v2");
        next.sealed = vec![4];
        next.key_id = "k2".to_owned();
        store.replace_role(next.clone()).await.unwrap();
        assert_eq!(store.all_roles().await.unwrap(), vec![next]);
    }

    #[tokio::test]
    async fn credentials_pooler_verifier_lists_pooled_kinds_and_two_columns() {
        let store = store().await;
        for (name, kind) in [
            ("w", RoleKind::Writer),
            ("t", RoleKind::TableApi),
            ("e", RoleKind::Egress),
            ("r", RoleKind::Relay),
        ] {
            store
                .insert_role(role(name, "a", kind, name))
                .await
                .unwrap();
        }
        let rows = store.run_fenced(PoolerView).await.unwrap();
        assert_eq!(rows, vec!["e", "t", "w"]);
    }

    struct PoolerView;

    #[async_trait]
    impl Transition for PoolerView {
        type Out = Vec<String>;
        const MODE: Mode = Mode::Read;

        async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
            let rows = tx
                .all::<(String, String)>(
                    "SELECT rolname, rolpassword FROM pooler_verifier ORDER BY rolname",
                    &[],
                )
                .await?;
            Ok(rows
                .into_iter()
                .map(|(name, password)| {
                    assert_eq!(name, password);
                    name
                })
                .collect())
        }
    }

    #[tokio::test]
    async fn credentials_delete_org_removes_only_that_org_and_delete_role_one_row() {
        let store = store().await;
        let a = OrgId::new("a");
        store
            .insert_role(role("a1", "a", RoleKind::Writer, "v"))
            .await
            .unwrap();
        store
            .insert_role(role("a2", "a", RoleKind::Egress, "v"))
            .await
            .unwrap();
        store
            .insert_role(role("b1", "b", RoleKind::Writer, "v"))
            .await
            .unwrap();
        store.insert_query_token(token("a")).await.unwrap();
        store.insert_query_token(token("b")).await.unwrap();
        store
            .insert_service_token(service(Some("a"), "sa"), None)
            .await
            .unwrap();
        store
            .insert_service_token(service(Some("b"), "sb"), None)
            .await
            .unwrap();
        store
            .insert_service_token(service(None, "global"), None)
            .await
            .unwrap();

        store.delete_role("a2").await.unwrap();
        let names: Vec<_> = store
            .all_roles()
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.role)
            .collect();
        assert_eq!(names, vec!["a1", "b1"]);

        store.delete_org(&a).await.unwrap();
        let names: Vec<_> = store
            .all_roles()
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.role)
            .collect();
        assert_eq!(names, vec!["b1"]);
        let tokens = store.query_tokens().await.unwrap();
        assert_eq!(tokens, vec![token("b")]);
        assert!(store.service_tokens(Some(&a)).await.unwrap().is_empty());
        assert_eq!(
            store
                .service_tokens(Some(&OrgId::new("b")))
                .await
                .unwrap()
                .len(),
            1
        );
        let global = store.service_tokens(None).await.unwrap();
        assert_eq!(global.len(), 1);
        assert_eq!(global[0].name, "global");
    }

    #[tokio::test]
    async fn credentials_query_token_insert_keeps_first_and_replace_swaps() {
        let store = store().await;
        let first = token("a");
        let mut second = token("a");
        second.hash = [8; 32];
        assert_eq!(
            store.insert_query_token(first.clone()).await.unwrap(),
            first
        );
        assert_eq!(
            store.insert_query_token(second.clone()).await.unwrap(),
            first
        );
        store.replace_query_token(second.clone()).await.unwrap();
        assert_eq!(store.query_tokens().await.unwrap(), vec![second]);
    }

    #[tokio::test]
    async fn credentials_delete_service_token_reports_whether_a_row_went() {
        let store = store().await;
        let row = service(None, "g");
        store.insert_service_token(row.clone(), None).await.unwrap();
        assert!(store.delete_service_token(row.id).await.unwrap());
        assert!(!store.delete_service_token(row.id).await.unwrap());
    }

    #[tokio::test]
    async fn credentials_p1310_service_tokens_page_by_id_across_orgs() {
        let store = store().await;
        let mut keyed = service(Some("a"), "k");
        keyed.key_id = Some(Uuid::new_v4());
        let mut rows = vec![keyed, service(Some("b"), "sb"), service(None, "g")];
        for row in &rows {
            assert!(store.insert_service_token(row.clone(), None).await.unwrap());
        }
        rows.sort_by_key(|row| row.id);
        let first = store.service_tokens_after(None, 2).await.unwrap();
        assert_eq!(first, rows[..2]);
        let rest = store
            .service_tokens_after(Some(first[1].id), 2)
            .await
            .unwrap();
        assert_eq!(rest, rows[2..]);
    }

    #[tokio::test]
    async fn token_role_service_tokens_carry_their_role_and_a_global_token_none() {
        let store = store().await;
        let mut minted = Vec::new();
        for role in ["admin", "writer", "reader"] {
            let mut row = service(Some("a"), role);
            row.role = Some(role.to_owned());
            store.insert_service_token(row.clone(), None).await.unwrap();
            minted.push(row);
        }
        let global = service(None, "g");
        store
            .insert_service_token(global.clone(), None)
            .await
            .unwrap();

        let mut listed = store.service_tokens(Some(&OrgId::new("a"))).await.unwrap();
        listed.sort_by(|a, b| a.name.cmp(&b.name));
        minted.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(listed, minted);
        assert_eq!(store.service_tokens(None).await.unwrap(), vec![global]);
    }

    #[tokio::test]
    async fn token_role_another_value_is_refused() {
        let store = store().await;
        let mut row = service(Some("a"), "ci");
        row.role = Some("owner".to_owned());
        assert!(matches!(
            store.insert_service_token(row, None).await,
            Err(CredentialError::Backend(_))
        ));
        assert!(
            store
                .service_tokens(Some(&OrgId::new("a")))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn kind_a_deploy_row_round_trips_beside_a_service_row() {
        let store = store().await;
        let service_row = service(Some("a"), "ci");
        let mut deploy_row = service(Some("a"), "web");
        deploy_row.kind = TokenKind::Deploy;
        store
            .insert_service_token(service_row.clone(), None)
            .await
            .unwrap();
        store
            .insert_service_token(deploy_row.clone(), None)
            .await
            .unwrap();

        let mut listed = store.service_tokens(Some(&OrgId::new("a"))).await.unwrap();
        listed.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(listed, vec![service_row, deploy_row]);
    }

    #[tokio::test]
    async fn kind_another_value_fails_the_check() {
        let store = store().await;
        let refused = store
            .run_fenced(RawServiceToken {
                id: Uuid::new_v4().to_string(),
                kind: "other",
            })
            .await;
        assert!(refused.is_err());
        assert!(
            store
                .service_tokens(Some(&OrgId::new("a")))
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// An insert with a raw `kind`, past `TokenKind`, to reach the column CHECK.
    struct RawServiceToken {
        id: String,
        kind: &'static str,
    }

    #[async_trait]
    impl Transition for RawServiceToken {
        type Out = ();
        const MODE: Mode = Mode::Write;

        async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
            let args = [
                Arg::Text(&self.id),
                Arg::Text("a"),
                Arg::Text("x"),
                Arg::Bytes(&[3; 32]),
                Arg::Text("reader"),
                Arg::Text(self.kind),
                Arg::Null,
            ];
            tx.exec(INSERT_SERVICE_TOKEN, &args).await?;
            Ok(())
        }
    }
}
