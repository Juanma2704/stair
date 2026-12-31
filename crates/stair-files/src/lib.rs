// SPDX-License-Identifier: Apache-2.0
//! Phase 15 files: blobs as rows in Stair Tables.
//!
//! Every file rule lives here: path checks, key construction, the upload state machine, the
//! register and delete transactions, the pending cap and listing. Org-database work goes through
//! `OrgDatabases::in_transaction`; S3 work goes through [`BlobStore`], which the binary implements.

mod blob;
mod error;
mod list;
mod model;
mod path;
mod service;
mod settings;
mod sql;
mod upload;

#[cfg(feature = "test-util")]
mod memory;

pub use blob::{BlobError, BlobKey, BlobStore, SignedUrl};
pub use error::FileError;
#[cfg(feature = "test-util")]
pub use memory::MemBlobs;
pub use model::{
    DownloadRequest, FileRow, IssueUpload, IssuedUpload, ListEntry, ListPage, ListRequest, Order,
    UploadId,
};
pub use service::{FILES_TABLE, FileService};
pub use settings::{FileSettings, SettingsError};
