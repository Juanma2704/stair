// SPDX-License-Identifier: Apache-2.0
//! [`FileService`]: construction, the helpers every method shares, download and delete.

use std::sync::Arc;

use stair_bridge::PgSession;
use stair_bridge::table_sql::Statement;
use stair_table::{
    Bounds, OrgDatabases, OrgId, Principal, Privilege, ResolvedTable, TableDirectory, TableName,
    TxnMode,
};
use uuid::Uuid;

use crate::blob::{BlobError, BlobKey, BlobStore, SignedUrl};
use crate::error::FileError;
use crate::model::{DownloadRequest, FileRow};
use crate::path::validate_path;
use crate::settings::FileSettings;
use crate::sql::{self, StoredFile};

/// The reserved table label every method resolves (D1). The controller's `FILES_LABEL` equals it.
pub const FILES_TABLE: &str = "files";

/// Attempts of a write that loses the one-current-row index race, before `WriteConflict` (D4).
/// Register and delete run their own loop: a generic wrapper around the transaction closure
/// makes the call future not provably `Send`.
pub(crate) const WRITE_ATTEMPTS: usize = 3;

pub struct FileService {
    directory: Arc<dyn TableDirectory>,
    pub(crate) orgs: Arc<OrgDatabases>,
    pub(crate) store: Arc<dyn BlobStore>,
    pub(crate) settings: FileSettings,
    pub(crate) bounds: Bounds,
    files: TableName,
}

impl FileService {
    pub fn new(
        directory: Arc<dyn TableDirectory>,
        orgs: Arc<OrgDatabases>,
        store: Arc<dyn BlobStore>,
        settings: FileSettings,
        bounds: Bounds,
    ) -> Self {
        Self {
            directory,
            orgs,
            store,
            settings,
            bounds,
            files: TableName::new(FILES_TABLE),
        }
    }

    /// The org's `files` table. An unknown org, an org that is not ready, or files off is
    /// `Table(NotFound)`. An org id with a `/` can never name a key prefix.
    pub(crate) async fn resolve(&self, org: &OrgId) -> Result<ResolvedTable, FileError> {
        if org.as_str().contains('/') {
            return Err(stair_table::TableError::NotFound.into());
        }
        Ok(self.directory.resolve(org, &self.files).await?)
    }

    pub(crate) fn blob_error(&self, error: BlobError) -> FileError {
        FileError::from_blob(error, self.bounds.unavailable_retry_after)
    }

    /// F2: a stored key must be exactly `orgs/{org}/blobs/{version}`.
    pub(crate) fn checked_key(
        &self,
        org: &OrgId,
        path: &str,
        version: Uuid,
        stored: Option<&str>,
    ) -> Result<BlobKey, FileError> {
        let key = BlobKey::new(org, version);
        if stored.is_some_and(|stored| key.matches(stored)) {
            return Ok(key);
        }
        tracing::error!(
            org = org.as_str(),
            path,
            version = %version,
            stored_key = stored.unwrap_or(""),
            "file key does not match its version"
        );
        Err(FileError::Integrity)
    }

    /// Read-only in the database. Returns a URL only after the F2 check and a HEAD that matches
    /// the row's size.
    pub async fn download(
        &self,
        org: &OrgId,
        caller: &Principal,
        req: DownloadRequest,
    ) -> Result<SignedUrl, FileError> {
        validate_path(&req.path)?;
        let ttl = match req.expires_in {
            None => self.settings.download_url_ttl,
            Some(asked) if asked.is_zero() || asked > self.settings.download_url_max => {
                return Err(FileError::InvalidRequest("expires_in"));
            }
            Some(asked) => asked,
        };
        let table = self.resolve(org).await?;
        let (path, version) = (req.path, req.version);
        let stored = self
            .orgs
            .in_transaction(
                &table,
                caller,
                Privilege::Read,
                &self.bounds,
                TxnMode::ReadOnly,
                async move |db| {
                    let stmt = match version {
                        Some(version) => sql::live_version(&path, version),
                        None => sql::current_live(&path),
                    };
                    read_file(db, &stmt).await
                },
            )
            .await?
            .ok_or(FileError::FileNotFound)?;
        let key = self.checked_key(
            org,
            &stored.row.path,
            stored.row.version,
            stored.key.as_deref(),
        )?;
        let head = self
            .store
            .head(&key)
            .await
            .map_err(|error| self.blob_error(error))?;
        if head.is_none() || head != stored.row.size {
            tracing::error!(
                org = org.as_str(),
                path = stored.row.path,
                version = %stored.row.version,
                key = key.as_str(),
                "object is missing or its size differs from the row"
            );
            return Err(FileError::Integrity);
        }
        self.store
            .presign_get(&key, ttl)
            .await
            .map_err(|error| self.blob_error(error))
    }

    /// Archives the current row and inserts a tombstone in one transaction. Never calls S3.
    pub async fn delete(
        &self,
        org: &OrgId,
        caller: &Principal,
        path: &str,
    ) -> Result<FileRow, FileError> {
        validate_path(path)?;
        let table = self.resolve(org).await?;
        // Owned captures only: a borrowing closure makes the call future not provably `Send`.
        let path = path.to_owned();
        for _ in 0..WRITE_ATTEMPTS {
            let path = path.clone();
            let attempt = self
                .orgs
                .in_transaction(
                    &table,
                    caller,
                    Privilege::Write,
                    &self.bounds,
                    TxnMode::ReadCommitted,
                    async move |db| {
                        // A register that archived the row while this waited on its lock hides
                        // the new current row from the first statement's snapshot; the second
                        // statement sees it.
                        let mut current = read_file(db, &sql::lock_current(&path)).await?;
                        if current.is_none() {
                            current = read_file(db, &sql::lock_current(&path)).await?;
                        }
                        let current = current
                            .filter(|current| !current.row.is_delete_marker)
                            .ok_or(FileError::FileNotFound)?;
                        db.execute_statement(&sql::archive(current.row.version))
                            .await?;
                        let version = Uuid::new_v4();
                        db.execute_statement(&sql::insert_tombstone(&path, version))
                            .await?;
                        read_file(db, &sql::file_by_version(version))
                            .await?
                            .map(|stored| stored.row)
                            .ok_or(FileError::Integrity)
                    },
                )
                .await;
            match attempt {
                Err(error) if error.is_unique_violation() => {}
                done => return done,
            }
        }
        Err(FileError::WriteConflict)
    }
}

/// One file row, or `None`.
pub(crate) async fn read_file(
    db: &mut PgSession,
    stmt: &Statement,
) -> Result<Option<StoredFile>, FileError> {
    let rows = db.query_statement_rows(stmt).await?;
    rows.first().map(sql::parse_file).transpose()
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_table_name_is_the_reserved_label() {
        assert_eq!(super::FILES_TABLE, "files");
    }
}
