// SPDX-License-Identifier: Apache-2.0
//! Caller-visible types (program § 1.1).

use std::time::Duration;

use uuid::Uuid;

use crate::blob::SignedUrl;

/// Equals the version UUID in the key (PD7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UploadId(pub Uuid);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IssueUpload {
    pub path: String,
    pub size: u64,
    pub content_type: String,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IssuedUpload {
    pub upload: UploadId,
    pub url: SignedUrl,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DownloadRequest {
    pub path: String,
    pub version: Option<Uuid>,
    pub expires_in: Option<Duration>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    Asc,
    Desc,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListRequest {
    pub prefix: String,
    pub cursor: Option<String>,
    pub order: Order,
    pub limit: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListPage {
    pub entries: Vec<ListEntry>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ListEntry {
    File(FileRow),
    Folder { path: String },
}

/// A file row as callers see it. The stored key stays inside the service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileRow {
    pub path: String,
    pub version: Uuid,
    pub size: Option<u64>,
    pub sha256: Option<String>,
    pub content_type: Option<String>,
    pub is_delete_marker: bool,
    /// RFC 3339 UTC with whole seconds.
    pub created_at: String,
    pub archived_at: Option<String>,
}

/// The four states of an upload row (D4). Only `Pending` changes, and only once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UploadState {
    Pending,
    Registered,
    Rejected,
    Expired,
}

impl UploadState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Registered => "registered",
            Self::Rejected => "rejected",
            Self::Expired => "expired",
        }
    }

    pub(crate) fn parse(text: &str) -> Option<Self> {
        [
            Self::Pending,
            Self::Registered,
            Self::Rejected,
            Self::Expired,
        ]
        .into_iter()
        .find(|state| state.as_str() == text)
    }
}
