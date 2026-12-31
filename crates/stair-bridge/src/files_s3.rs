// SPDX-License-Identifier: Apache-2.0
//! Phase 15 file bytes: `HEAD` and presigned `PUT`/`GET` on the files bucket (program § 1.3).
//!
//! Behind feature `s3`. Credentials come from the ambient AWS chain. The key is built by the
//! caller (`stair-files`), never here.

use std::time::{Duration, SystemTime};

use aws_sdk_s3::config::http::HttpResponse;
use aws_sdk_s3::error::{DisplayErrorContext, SdkError};
use aws_sdk_s3::presigning::PresigningConfig;

const BUCKET_ENV: &str = "STAIR_TABLE_API_FILES_S3_BUCKET";
const REGION_ENV: &str = "STAIR_TABLE_API_FILES_S3_REGION";
const ENDPOINT_ENV: &str = "STAIR_TABLE_API_FILES_S3_ENDPOINT";
const PATH_STYLE_ENV: &str = "STAIR_TABLE_API_FILES_S3_PATH_STYLE";

/// The files bucket, from `STAIR_TABLE_API_FILES_S3_*`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilesS3Config {
    /// The bucket that holds file bytes only.
    pub bucket: String,
    /// Overrides the ambient region.
    pub region: Option<String>,
    /// A custom endpoint, for MinIO or LocalStack.
    pub endpoint: Option<String>,
    /// Path-style addressing, which custom endpoints usually need.
    pub path_style: bool,
}

/// A files S3 setting that cannot be used.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum S3ConfigError {
    /// A required variable is unset.
    #[error("{0} is required")]
    Missing(&'static str),
    /// A variable holds a value this setting refuses.
    #[error("{0} is not a valid value")]
    Invalid(&'static str),
}

impl FilesS3Config {
    /// # Errors
    ///
    /// [`S3ConfigError::Missing`] without a bucket; [`S3ConfigError::Invalid`] for a
    /// `_PATH_STYLE` other than `true` or `false`.
    pub fn from_env() -> Result<Self, S3ConfigError> {
        let var = |name| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
        let path_style = match var(PATH_STYLE_ENV).as_deref() {
            None | Some("false") => false,
            Some("true") => true,
            Some(_) => return Err(S3ConfigError::Invalid(PATH_STYLE_ENV)),
        };
        Ok(Self {
            bucket: var(BUCKET_ENV).ok_or(S3ConfigError::Missing(BUCKET_ENV))?,
            region: var(REGION_ENV),
            endpoint: var(ENDPOINT_ENV),
            path_style,
        })
    }
}

/// The same split as `BlobError` in `stair-files`, which bridge must not depend on.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum S3Fault {
    /// 5xx, timeout, connection or credential-fetch failure. Retry may succeed.
    #[error("unavailable: {0}")]
    Unavailable(String),
    /// 403, 400, a missing bucket, or any other non-404 4xx. Retry will not succeed.
    #[error("refused: {0}")]
    Refused(String),
}

/// A presigned request: the URL, the headers the client must send, and when it stops working.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Presigned {
    /// The signed URL.
    pub url: String,
    /// The client must send these exactly.
    pub headers: Vec<(String, String)>,
    /// Issue time plus the requested lifetime.
    pub expires_at: SystemTime,
}

/// `HEAD` and presign on the files bucket.
pub struct S3Blobs {
    client: aws_sdk_s3::Client,
    bucket: String,
}

impl S3Blobs {
    /// Builds the client from the ambient credential chain. No request is made.
    ///
    /// # Errors
    ///
    /// Never today; the signature keeps the room the program names.
    pub async fn connect(config: &FilesS3Config) -> Result<Self, S3ConfigError> {
        let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
        if let Some(region) = &config.region {
            loader = loader.region(aws_config::Region::new(region.clone()));
        }
        let shared = loader.load().await;
        let mut builder =
            aws_sdk_s3::config::Builder::from(&shared).force_path_style(config.path_style);
        if let Some(endpoint) = &config.endpoint {
            builder = builder.endpoint_url(endpoint);
        }
        Ok(Self {
            client: aws_sdk_s3::Client::from_conf(builder.build()),
            bucket: config.bucket.clone(),
        })
    }

    /// `Ok(None)` for a 404 on an existing bucket. Any other answer that is not 200 is a fault.
    ///
    /// # Errors
    ///
    /// [`S3Fault`] for every answer other than 200 and 404.
    pub async fn head(&self, key: &str) -> Result<Option<u64>, S3Fault> {
        let sent = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await;
        match sent {
            Ok(out) => Ok(Some(
                out.content_length()
                    .and_then(|length| u64::try_from(length).ok())
                    .ok_or_else(|| S3Fault::Refused("head: no content length".to_owned()))?,
            )),
            // A HEAD answers 404 for a missing bucket too; only a present bucket makes it a
            // missing object. Otherwise register would reject every upload for good.
            Err(SdkError::ServiceError(error)) if error.err().is_not_found() => {
                match self.client.head_bucket().bucket(&self.bucket).send().await {
                    Ok(_) => Ok(None),
                    Err(error) => Err(fault(&error)),
                }
            }
            Err(error) => Err(fault(&error)),
        }
    }

    /// A `PUT` with `Content-Length: size` and `If-None-Match: *`.
    ///
    /// # Errors
    ///
    /// [`S3Fault`] when the request cannot be signed.
    pub async fn presign_put(
        &self,
        key: &str,
        size: u64,
        ttl: Duration,
    ) -> Result<Presigned, S3Fault> {
        let length = i64::try_from(size).map_err(|_| S3Fault::Refused("size".to_owned()))?;
        let signed = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_length(length)
            .if_none_match("*")
            .presigned(presigning(ttl)?)
            .await
            .map_err(|error| fault(&error))?;
        Ok(presigned(&signed, ttl))
    }

    /// A `GET` of exactly `key`.
    ///
    /// # Errors
    ///
    /// [`S3Fault`] when the request cannot be signed.
    pub async fn presign_get(&self, key: &str, ttl: Duration) -> Result<Presigned, S3Fault> {
        let signed = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .presigned(presigning(ttl)?)
            .await
            .map_err(|error| fault(&error))?;
        Ok(presigned(&signed, ttl))
    }
}

fn presigning(ttl: Duration) -> Result<PresigningConfig, S3Fault> {
    PresigningConfig::expires_in(ttl).map_err(|error| S3Fault::Refused(error.to_string()))
}

fn presigned(signed: &aws_sdk_s3::presigning::PresignedRequest, ttl: Duration) -> Presigned {
    Presigned {
        url: signed.uri().to_owned(),
        headers: signed
            .headers()
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect(),
        expires_at: SystemTime::now() + ttl,
    }
}

/// 5xx, a timeout, a connection failure or a credential fetch is retryable; any other answer is
/// not. The message is the SDK's, never a credential.
fn fault<E: std::error::Error + 'static>(error: &SdkError<E, HttpResponse>) -> S3Fault {
    let reason = DisplayErrorContext(error).to_string();
    match error {
        SdkError::ServiceError(_) | SdkError::ResponseError(_) => {
            match error.raw_response().map(|raw| raw.status().as_u16()) {
                Some(status) if status < 500 => S3Fault::Refused(reason),
                _ => S3Fault::Unavailable(reason),
            }
        }
        SdkError::ConstructionFailure(_) => S3Fault::Refused(reason),
        _ => S3Fault::Unavailable(reason),
    }
}
