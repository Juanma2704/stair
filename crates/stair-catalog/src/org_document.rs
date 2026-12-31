// SPDX-License-Identifier: Apache-2.0
//! The stored org document and its revision token (P12.24 D-RW27). One row per
//! org, read and written through the fenced authority transaction.

use async_trait::async_trait;
use sha2::{Digest, Sha256};

use crate::db::tx::StoreError;
use crate::db::{Arg, Mode, Transition, Tx};
use crate::sql_store::SqlJobSpecStore;
use crate::{BackendError, OrgId};

const SELECT_DOC: &str = "SELECT revision, document FROM org_document WHERE org = $1";
const INSERT_DOC: &str = "INSERT INTO org_document (org, revision, document, \"by\") \
     VALUES ($1, $2, $3, $4) ON CONFLICT (org) DO NOTHING";
const UPDATE_DOC: &str = "UPDATE org_document SET revision = $2, document = $3, \"by\" = $4 \
     WHERE org = $1 AND revision = $5";
const DELETE_DOC: &str = "DELETE FROM org_document WHERE org = $1";
const LIST_DOCS: &str = "SELECT org, revision FROM org_document ORDER BY org";

/// What `GetOrgDocument` returns: the authored text byte for byte and its token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredOrgDocument {
    pub revision: String,
    pub document: String,
}

/// The token of `document`: `sha256:` and 64 lower-case hex digits over its bytes as sent.
#[must_use]
pub fn org_document_revision(document: &str) -> String {
    let digest = Sha256::digest(document.as_bytes());
    format!("sha256:{digest:x}")
}

#[derive(Debug, thiserror::Error)]
pub enum OrgDocumentError {
    /// A newer owner holds the fence. Stop issuing writes.
    #[error("catalog fenced by a newer owner")]
    Fenced,
    #[error("org document store failure")]
    Backend(#[source] BackendError),
}

#[async_trait]
pub trait OrgDocuments: Send + Sync + 'static {
    /// The stored document of `org`; `None` when no apply has written one.
    async fn org_document(
        &self,
        org: &OrgId,
    ) -> Result<Option<StoredOrgDocument>, OrgDocumentError>;

    /// Stores `document` as `org`'s row. `base` is the token the row must still
    /// hold (`None`: the row must not exist). `Ok(false)` is a lost compare-and-set.
    async fn put_org_document(
        &self,
        org: &OrgId,
        base: Option<&str>,
        document: &str,
        by: &str,
    ) -> Result<bool, OrgDocumentError>;

    /// Deletes the stored document. Absent is success.
    async fn delete_org_document(&self, org: &OrgId) -> Result<(), OrgDocumentError>;

    /// Every stored org and its revision token, in org order. A dropped org keeps its row.
    async fn list_org_documents(&self) -> Result<Vec<(OrgId, String)>, OrgDocumentError>;
}

struct Read {
    org: String,
}

struct Write {
    org: String,
    base: Option<String>,
    document: String,
    by: String,
}

struct DeleteDoc {
    org: String,
}

struct ListDocs;

#[async_trait]
impl Transition for DeleteDoc {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        tx.exec(DELETE_DOC, &[Arg::Text(&self.org)]).await?;
        Ok(())
    }
}

#[async_trait]
impl Transition for ListDocs {
    type Out = Vec<(String, String)>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        tx.all::<(String, String)>(LIST_DOCS, &[]).await
    }
}

#[async_trait]
impl Transition for Read {
    type Out = Option<StoredOrgDocument>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = tx
            .one::<(String, String)>(SELECT_DOC, &[Arg::Text(&self.org)])
            .await?;
        Ok(row.map(|(revision, document)| StoredOrgDocument { revision, document }))
    }
}

#[async_trait]
impl Transition for Write {
    type Out = bool;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let revision = org_document_revision(&self.document);
        let head = [
            Arg::Text(&self.org),
            Arg::Text(&revision),
            Arg::Text(&self.document),
            Arg::Text(&self.by),
        ];
        let changed = match &self.base {
            None => tx.exec(INSERT_DOC, &head).await?,
            Some(base) => {
                let args = [head[0], head[1], head[2], head[3], Arg::Text(base)];
                tx.exec(UPDATE_DOC, &args).await?
            }
        };
        Ok(changed == 1)
    }
}

pub(crate) fn answered<T>(result: Result<T, StoreError>) -> Result<T, OrgDocumentError> {
    result.map_err(|error| match error {
        StoreError::Fenced => OrgDocumentError::Fenced,
        other => OrgDocumentError::Backend(BackendError::from_source(
            "org document transaction failed",
            other,
        )),
    })
}

#[async_trait]
impl OrgDocuments for SqlJobSpecStore {
    async fn org_document(
        &self,
        org: &OrgId,
    ) -> Result<Option<StoredOrgDocument>, OrgDocumentError> {
        let org = org.as_str().to_owned();
        answered(self.run_fenced(Read { org }).await)
    }

    async fn put_org_document(
        &self,
        org: &OrgId,
        base: Option<&str>,
        document: &str,
        by: &str,
    ) -> Result<bool, OrgDocumentError> {
        let write = Write {
            org: org.as_str().to_owned(),
            base: base.map(str::to_owned),
            document: document.to_owned(),
            by: by.to_owned(),
        };
        answered(self.run_fenced(write).await)
    }

    async fn delete_org_document(&self, org: &OrgId) -> Result<(), OrgDocumentError> {
        let org = org.as_str().to_owned();
        answered(self.run_fenced(DeleteDoc { org }).await)
    }

    async fn list_org_documents(&self) -> Result<Vec<(OrgId, String)>, OrgDocumentError> {
        let rows = answered(self.run_fenced(ListDocs).await)?;
        Ok(rows
            .into_iter()
            .map(|(org, revision)| (OrgId::new(org), revision))
            .collect())
    }
}
