// SPDX-License-Identifier: Apache-2.0
//! Issue and register (D3, D4, D10; program § 4.1, § 4.2).

use stair_bridge::PgSession;
use stair_table::{OrgId, Principal, Privilege, TxnMode};
use uuid::Uuid;

use crate::blob::BlobKey;
use crate::error::FileError;
use crate::model::{FileRow, IssueUpload, IssuedUpload, UploadId, UploadState};
use crate::path::validate_path;
use crate::service::{FileService, WRITE_ATTEMPTS, read_file};
use crate::sql::{self, parse_count};

/// What a register transaction decided. A refusal that sets a state is a value, so the
/// transaction commits that state; `Err` always rolls back.
enum Outcome {
    Registered(FileRow),
    Refused(FileError),
}

fn valid_sha256(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

impl FileService {
    /// Validates before any I/O. On `Ok`, an upload row in `pending` is committed. On any `Err`,
    /// no URL exists. A presign failure after commit leaves a `pending` row with no bytes.
    pub async fn issue(
        &self,
        org: &OrgId,
        caller: &Principal,
        req: IssueUpload,
    ) -> Result<IssuedUpload, FileError> {
        validate_path(&req.path)?;
        if req.size == 0 {
            return Err(FileError::InvalidRequest("size"));
        }
        if req.size > self.settings.max_file_bytes {
            return Err(FileError::TooLarge {
                max: self.settings.max_file_bytes,
            });
        }
        if !valid_sha256(&req.sha256) {
            return Err(FileError::InvalidRequest("sha256"));
        }
        if req.content_type.contains('\0') {
            return Err(FileError::InvalidRequest("content_type"));
        }
        let table = self.resolve(org).await?;
        let version = Uuid::new_v4();
        let key = BlobKey::new(org, version);
        let cap = self.settings.pending_cap;
        let window = self.settings.register_window.as_secs();
        let (key_text, size) = (key.as_str().to_owned(), req.size);
        self.orgs
            .in_transaction(
                &table,
                caller,
                Privilege::Write,
                &self.bounds,
                TxnMode::ReadCommitted,
                async move |db| {
                    db.execute_statement(&sql::issue_lock()).await?;
                    let row = db.query_row_text(&sql::count_pending()).await?;
                    if parse_count(&row)? >= u64::from(cap) {
                        return Err(FileError::PendingCap { cap });
                    }
                    db.execute_statement(&sql::insert_upload(version, &req, &key_text, window))
                        .await?;
                    Ok(())
                },
            )
            .await?;
        let url = self
            .store
            .presign_put(&key, size, self.settings.upload_url_ttl)
            .await
            .map_err(|error| self.blob_error(error))?;
        Ok(IssuedUpload {
            upload: UploadId(version),
            url,
        })
    }

    /// Idempotent. A repeat on a `registered` upload returns the stored file row. A failure leaves
    /// the upload `pending` unless the method itself moved it to `rejected` or `expired`.
    pub async fn register(
        &self,
        org: &OrgId,
        caller: &Principal,
        upload: UploadId,
    ) -> Result<FileRow, FileError> {
        let table = self.resolve(org).await?;
        let id = upload.0;
        let first = self
            .orgs
            .in_transaction(
                &table,
                caller,
                Privilege::Write,
                &self.bounds,
                TxnMode::ReadOnly,
                async move |db| {
                    let rows = db.query_statement_rows(&sql::read_upload(id)).await?;
                    rows.first().map(sql::parse_upload).transpose()
                },
            )
            .await?
            .ok_or(FileError::UploadNotFound)?;
        let key = self.checked_key(org, &first.path, id, Some(&first.key))?;
        // HEAD runs outside any transaction. Another state is decided without it. A missing
        // object and a HEAD that never ran both leave `None`, and both reject a pending upload.
        let head = if first.state == UploadState::Pending && !first.expired {
            self.store
                .head(&key)
                .await
                .map_err(|error| self.blob_error(error))?
        } else {
            None
        };
        for _ in 0..WRITE_ATTEMPTS {
            // Owned captures only: a borrowing closure makes the call future not provably `Send`.
            let owned = key.clone();
            let attempt = self
                .orgs
                .in_transaction(
                    &table,
                    caller,
                    Privilege::Write,
                    &self.bounds,
                    TxnMode::ReadCommitted,
                    async move |db| register_in(db, id, &owned, head).await,
                )
                .await;
            match attempt {
                Ok(Outcome::Registered(row)) => return Ok(row),
                Ok(Outcome::Refused(error)) => return Err(error),
                Err(error) if error.is_unique_violation() => {}
                Err(error) => return Err(error),
            }
        }
        Err(FileError::WriteConflict)
    }
}

/// One register transaction: lock the upload row, then branch on its state.
async fn register_in(
    db: &mut PgSession,
    id: Uuid,
    key: &BlobKey,
    head: Option<u64>,
) -> Result<Outcome, FileError> {
    let rows = db.query_statement_rows(&sql::lock_upload(id)).await?;
    let Some(upload) = rows.first().map(sql::parse_upload).transpose()? else {
        return Ok(Outcome::Refused(FileError::UploadNotFound));
    };
    match upload.state {
        UploadState::Registered => {
            let stored = read_file(db, &sql::file_by_version(id)).await?;
            return Ok(match stored {
                Some(stored) => Outcome::Registered(stored.row),
                None => Outcome::Refused(FileError::Integrity),
            });
        }
        UploadState::Rejected => return Ok(Outcome::Refused(FileError::UploadRejected)),
        UploadState::Expired => return Ok(Outcome::Refused(FileError::UploadExpired)),
        UploadState::Pending => {}
    }
    if upload.expired {
        db.execute_statement(&sql::set_upload_state(id, UploadState::Expired))
            .await?;
        return Ok(Outcome::Refused(FileError::UploadExpired));
    }
    if head != Some(upload.size) {
        db.execute_statement(&sql::set_upload_state(id, UploadState::Rejected))
            .await?;
        return Ok(Outcome::Refused(FileError::UploadRejected));
    }
    if let Some(current) = read_file(db, &sql::lock_current(&upload.path)).await? {
        db.execute_statement(&sql::archive(current.row.version))
            .await?;
    }
    db.execute_statement(&sql::insert_file(
        &upload.path,
        id,
        key.as_str(),
        upload.size,
        &upload.sha256,
        &upload.content_type,
    ))
    .await?;
    db.execute_statement(&sql::set_upload_state(id, UploadState::Registered))
        .await?;
    let stored = read_file(db, &sql::file_by_version(id))
        .await?
        .ok_or(FileError::Integrity)?;
    Ok(Outcome::Registered(stored.row))
}

#[cfg(test)]
mod tests {
    use super::valid_sha256;

    #[test]
    fn sha256_is_64_lowercase_hex() {
        assert!(valid_sha256(&"a0".repeat(32)));
        assert!(!valid_sha256(&"A0".repeat(32)));
        assert!(!valid_sha256(&"a".repeat(63)));
        assert!(!valid_sha256(&"g".repeat(64)));
    }
}
