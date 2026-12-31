// SPDX-License-Identifier: Apache-2.0
//! Access-token rows (P17.4 D6, D13): a person's tokens, secret hashed. A table of their own,
//! so the token-hash list never carries one (PD1, AT-7). Written through the fenced authority
//! transaction, as the credential rows are.

use async_trait::async_trait;
use uuid::Uuid;

use crate::credentials::{answered, hash_of};
use crate::db::tx::StoreError;
use crate::db::{Arg, Mode, Transition, Tx};
use crate::sql_store::SqlJobSpecStore;
use crate::{CredentialError, OrgId};

const DELETE_EXPIRED: &str = "DELETE FROM access_token WHERE person = $1 AND expires_at <= $2";
const COUNT_PERSON: &str = "SELECT COUNT(*) FROM access_token WHERE person = $1";
const INSERT: &str = "INSERT INTO access_token \
     (id, person, name, hash, project, created_at, expires_at) VALUES ($1, $2, $3, $4, $5, $6, $7)";
const BY_ID: &str = "SELECT id, person, name, hash, project, created_at, expires_at \
     FROM access_token WHERE id = $1";
const BY_PERSON: &str = "SELECT id, person, name, hash, project, created_at, expires_at \
     FROM access_token WHERE person = $1 ORDER BY created_at, id";
const DELETE_ID: &str = "DELETE FROM access_token WHERE id = $1";
const DELETE_OWN: &str = "DELETE FROM access_token WHERE id = $1 AND person = $2";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessTokenRow {
    pub id: Uuid,
    /// `user:<sub>`.
    pub person: String,
    pub name: String,
    pub hash: [u8; 32],
    pub project: Option<OrgId>,
    pub created_at: i64,
    pub expires_at: i64,
}

#[async_trait]
pub trait AccessTokenStore: Send + Sync + 'static {
    /// One fenced write: deletes the person's rows with `expires_at <= row.created_at`, then
    /// inserts `row` unless `limit` rows remain. `false` when they do. Concurrent calls for one
    /// person can pass `limit`: the caller serializes them.
    async fn insert_access_token(
        &self,
        row: AccessTokenRow,
        limit: u32,
    ) -> Result<bool, CredentialError>;
    async fn access_token(&self, id: Uuid) -> Result<Option<AccessTokenRow>, CredentialError>;
    /// The person's rows, oldest first, expired ones included.
    async fn access_tokens(&self, person: &str) -> Result<Vec<AccessTokenRow>, CredentialError>;
    /// `person: Some` deletes only that person's row. `true` when a row was deleted.
    async fn delete_access_token(
        &self,
        id: Uuid,
        person: Option<&str>,
    ) -> Result<bool, CredentialError>;
}

type Columns = (String, String, String, Vec<u8>, Option<String>, i64, i64);

fn token_row(
    (id, person, name, hash, project, created_at, expires_at): Columns,
) -> Result<AccessTokenRow, StoreError> {
    Ok(AccessTokenRow {
        id: Uuid::parse_str(&id).map_err(|_| StoreError::Defect("stored access token id"))?,
        person,
        name,
        hash: hash_of(hash)?,
        project: project.map(OrgId::new),
        created_at,
        expires_at,
    })
}

struct Insert {
    row: AccessTokenRow,
    limit: u32,
}
struct ReadOne(String);
struct ReadPerson(String);
struct Delete {
    id: String,
    person: Option<String>,
}

#[async_trait]
impl Transition for Insert {
    type Out = bool;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = &self.row;
        let person = Arg::Text(&row.person);
        tx.exec(DELETE_EXPIRED, &[person, Arg::Int(row.created_at)])
            .await?;
        let held = tx.one::<(i64,)>(COUNT_PERSON, &[person]).await?;
        if held.is_some_and(|(n,)| n >= i64::from(self.limit)) {
            return Ok(false);
        }
        let id = row.id.to_string();
        let args = [
            Arg::Text(&id),
            person,
            Arg::Text(&row.name),
            Arg::Bytes(&row.hash),
            Arg::from(row.project.as_ref().map(OrgId::as_str)),
            Arg::Int(row.created_at),
            Arg::Int(row.expires_at),
        ];
        tx.exec(INSERT, &args).await?;
        Ok(true)
    }
}

#[async_trait]
impl Transition for ReadOne {
    type Out = Option<AccessTokenRow>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = tx.one::<Columns>(BY_ID, &[Arg::Text(&self.0)]).await?;
        row.map(token_row).transpose()
    }
}

#[async_trait]
impl Transition for ReadPerson {
    type Out = Vec<AccessTokenRow>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        tx.all::<Columns>(BY_PERSON, &[Arg::Text(&self.0)])
            .await?
            .into_iter()
            .map(token_row)
            .collect()
    }
}

#[async_trait]
impl Transition for Delete {
    type Out = bool;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let id = Arg::Text(&self.id);
        let deleted = match &self.person {
            Some(person) => tx.exec(DELETE_OWN, &[id, Arg::Text(person)]).await?,
            None => tx.exec(DELETE_ID, &[id]).await?,
        };
        Ok(deleted > 0)
    }
}

#[async_trait]
impl AccessTokenStore for SqlJobSpecStore {
    async fn insert_access_token(
        &self,
        row: AccessTokenRow,
        limit: u32,
    ) -> Result<bool, CredentialError> {
        answered(self.run_fenced(Insert { row, limit }).await)
    }

    async fn access_token(&self, id: Uuid) -> Result<Option<AccessTokenRow>, CredentialError> {
        answered(self.run_fenced(ReadOne(id.to_string())).await)
    }

    async fn access_tokens(&self, person: &str) -> Result<Vec<AccessTokenRow>, CredentialError> {
        answered(self.run_fenced(ReadPerson(person.to_owned())).await)
    }

    async fn delete_access_token(
        &self,
        id: Uuid,
        person: Option<&str>,
    ) -> Result<bool, CredentialError> {
        let delete = Delete {
            id: id.to_string(),
            person: person.map(str::to_owned),
        };
        answered(self.run_fenced(delete).await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CatalogStoreBackend;

    fn row(person: &str, created_at: i64, expires_at: i64) -> AccessTokenRow {
        AccessTokenRow {
            id: Uuid::new_v4(),
            person: person.to_owned(),
            name: "agent".to_owned(),
            hash: [5; 32],
            project: None,
            created_at,
            expires_at,
        }
    }

    #[tokio::test]
    async fn access_token_rows_round_trip_expire_and_delete_by_owner() {
        let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .unwrap();
        let expired = row("user:a", 10, 20);
        let mut live = row("user:a", 15, 100);
        live.project = Some(OrgId::new("shop"));
        let other = row("user:b", 10, 20);
        for seeded in [&live, &expired, &other] {
            assert!(store.insert_access_token(seeded.clone(), 3).await.unwrap());
        }
        assert_eq!(
            store.access_tokens("user:a").await.unwrap(),
            vec![expired.clone(), live.clone()]
        );
        assert_eq!(
            store.access_token(live.id).await.unwrap(),
            Some(live.clone())
        );

        // At its expiry second the old row is deleted, and its place is free.
        let next = row("user:a", 20, 100);
        assert!(store.insert_access_token(next.clone(), 2).await.unwrap());
        assert!(
            !store
                .insert_access_token(row("user:a", 20, 100), 2)
                .await
                .unwrap()
        );
        assert_eq!(
            store.access_tokens("user:a").await.unwrap(),
            vec![live.clone(), next]
        );
        assert_eq!(store.access_tokens("user:b").await.unwrap(), vec![other]);

        assert!(
            !store
                .delete_access_token(live.id, Some("user:b"))
                .await
                .unwrap()
        );
        assert!(
            store
                .delete_access_token(live.id, Some("user:a"))
                .await
                .unwrap()
        );
        assert!(!store.delete_access_token(live.id, None).await.unwrap());
        assert_eq!(store.access_token(live.id).await.unwrap(), None);
    }
}
