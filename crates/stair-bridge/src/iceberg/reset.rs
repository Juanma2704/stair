// SPDX-License-Identifier: Apache-2.0
//! Hand-written REST commit that tags the current `main` and removes it.
//!
//! iceberg-rust 0.10 keeps `TableCommit` crate-private, so this verb posts
//! [`TableRequirement`] / [`TableUpdate`] itself (P4.14 D6 step 7).

use std::collections::BTreeMap;

use iceberg::spec::{MAIN_BRANCH, SnapshotReference, SnapshotRetention};
use iceberg::table::Table;
use iceberg::{NamespaceIdent, TableIdent, TableRequirement, TableUpdate};
use serde::Deserialize;
use serde::Serialize;

use super::config::{IcebergAuth, IcebergConfig};
use super::error::{IcebergError, message_is_expired_credentials};
use crate::retry::RetryHint;
use crate::secret::{Secret, SecretRef, SecretSource};

const OAUTH_GRANT: &str = "client_credentials";
/// iceberg-catalog-rest sends this when `scope` is unset.
const DEFAULT_OAUTH_SCOPE: &str = "catalog";

/// What [`super::IcebergCatalog::reset_main`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ResetOutcome {
    /// `main` was removed and the tag now points at `expected_snapshot`.
    Reset,
    /// The tag already points at `expected_snapshot` and `main` is absent.
    /// No second commit was sent.
    AlreadyReset,
}

/// Auth material for the hand-written commit. Resolved once at connect.
#[derive(Clone)]
pub(crate) enum CommitAuth {
    Anonymous,
    Bearer(Secret<String>),
    OAuth {
        client_id: Option<String>,
        client_secret: Secret<String>,
        scope: Option<String>,
        token_url: String,
    },
}

#[derive(Clone)]
pub(crate) struct CommitHttp {
    pub(super) client: reqwest::Client,
    pub(super) uri: String,
    warehouse: String,
    auth: CommitAuth,
}

#[derive(Serialize)]
pub(crate) struct CommitBody {
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
}

#[derive(Deserialize)]
struct RestConfig {
    #[serde(default)]
    overrides: BTreeMap<String, String>,
    #[serde(default)]
    defaults: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
}

impl CommitHttp {
    pub(crate) fn from_config(
        config: &IcebergConfig,
        secrets: &SecretSource,
    ) -> Result<Self, IcebergError> {
        let client = reqwest::Client::builder()
            .build()
            .map_err(|err| IcebergError::Catalog {
                kind: "Unexpected",
                retry_hint: RetryHint::Permanent,
                message: "http client".to_owned(),
                source: Some(Box::new(err)),
            })?;
        Ok(Self {
            client,
            uri: config.uri.clone(),
            warehouse: config.warehouse.clone(),
            auth: commit_auth(config, secrets)?,
        })
    }

    pub(crate) async fn post_commit(
        &self,
        ident: &TableIdent,
        body: &CommitBody,
    ) -> Result<(), IcebergError> {
        let bearer = self.bearer().await?;
        let prefix = self.prefix(bearer.as_deref()).await?;
        let url = table_url(&self.uri, prefix.as_deref(), ident);
        let mut req = self.client.post(&url).json(body);
        if let Some(token) = bearer.as_deref() {
            req = req.bearer_auth(token);
        }
        let response = req.send().await.map_err(http_transport)?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        let text = response.text().await.unwrap_or_default();
        Err(classify_status(status.as_u16(), &text, ident))
    }

    pub(super) async fn bearer(&self) -> Result<Option<String>, IcebergError> {
        match &self.auth {
            CommitAuth::Anonymous => Ok(None),
            CommitAuth::Bearer(token) => Ok(Some(token.expose().to_owned())),
            CommitAuth::OAuth {
                client_id,
                client_secret,
                scope,
                token_url,
            } => {
                let token = exchange_token(
                    &self.client,
                    token_url,
                    client_id.as_deref(),
                    client_secret.expose(),
                    scope.as_deref(),
                )
                .await?;
                Ok(Some(token))
            }
        }
    }

    pub(super) async fn prefix(
        &self,
        bearer: Option<&str>,
    ) -> Result<Option<String>, IcebergError> {
        let url = format!("{}/v1/config", self.uri);
        let mut req = self
            .client
            .get(&url)
            .query(&[("warehouse", &self.warehouse)]);
        if let Some(token) = bearer {
            req = req.bearer_auth(token);
        }
        let response = req.send().await.map_err(http_transport)?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(classify_status(status.as_u16(), &text, &config_ident()));
        }
        let parsed: RestConfig = response.json().await.map_err(http_transport)?;
        let prefix = parsed
            .overrides
            .get("prefix")
            .or_else(|| parsed.defaults.get("prefix"))
            .filter(|value| !value.is_empty())
            .cloned();
        Ok(prefix)
    }
}

pub(crate) fn commit_auth(
    config: &IcebergConfig,
    secrets: &SecretSource,
) -> Result<CommitAuth, IcebergError> {
    match &config.auth {
        IcebergAuth::Anonymous => Ok(CommitAuth::Anonymous),
        IcebergAuth::Bearer(secret) => Ok(CommitAuth::Bearer(resolve_secret(secrets, secret)?)),
        IcebergAuth::OAuth2 {
            credential,
            scope,
            server_uri,
        } => {
            let raw = resolve_secret(secrets, credential)?;
            let (client_id, client_secret) = split_credential(raw.expose());
            let token_url = match server_uri {
                Some(uri) => uri.clone(),
                None => format!("{}/v1/oauth/tokens", config.uri),
            };
            Ok(CommitAuth::OAuth {
                client_id,
                client_secret: Secret::new(client_secret),
                scope: scope.clone(),
                token_url,
            })
        }
    }
}

fn resolve_secret(
    secrets: &SecretSource,
    secret: &SecretRef,
) -> Result<Secret<String>, IcebergError> {
    match secret {
        SecretRef::Named(name) => Ok(secrets.resolve(name)?),
        SecretRef::Literal(value) => Ok(value.clone()),
    }
}

fn split_credential(credential: &str) -> (Option<String>, String) {
    match credential.split_once(':') {
        Some((client_id, client_secret)) => (Some(client_id.to_owned()), client_secret.to_owned()),
        None => (None, credential.to_owned()),
    }
}

async fn exchange_token(
    client: &reqwest::Client,
    token_url: &str,
    client_id: Option<&str>,
    client_secret: &str,
    scope: Option<&str>,
) -> Result<String, IcebergError> {
    let mut form = vec![
        ("grant_type", OAUTH_GRANT),
        ("client_secret", client_secret),
        ("scope", scope.unwrap_or(DEFAULT_OAUTH_SCOPE)),
    ];
    if let Some(client_id) = client_id {
        form.push(("client_id", client_id));
    }
    let response = client
        .post(token_url)
        .form(&form)
        .send()
        .await
        .map_err(http_transport)?;
    let status = response.status();
    if !status.is_success() {
        let text = response.text().await.unwrap_or_default();
        return Err(classify_status(status.as_u16(), &text, &config_ident()));
    }
    let parsed: TokenResponse = response.json().await.map_err(http_transport)?;
    Ok(parsed.access_token)
}

/// `None` means [`ResetOutcome::AlreadyReset`]: do not POST.
pub(crate) fn reset_commit(table: &Table, expected_snapshot: i64, tag: &str) -> Option<CommitBody> {
    if already_reset(table, expected_snapshot, tag) {
        None
    } else {
        Some(reset_commit_body(table, expected_snapshot, tag))
    }
}

/// Requirements and updates for one reset. The tag is the caller's string.
pub(crate) fn reset_commit_body(table: &Table, expected_snapshot: i64, tag: &str) -> CommitBody {
    let uuid = table.metadata().uuid();
    CommitBody {
        requirements: vec![
            TableRequirement::UuidMatch { uuid },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_owned(),
                snapshot_id: Some(expected_snapshot),
            },
        ],
        updates: vec![
            TableUpdate::SetSnapshotRef {
                ref_name: tag.to_owned(),
                reference: SnapshotReference::new(
                    expected_snapshot,
                    SnapshotRetention::Tag {
                        max_ref_age_ms: None,
                    },
                ),
            },
            TableUpdate::RemoveSnapshotRef {
                ref_name: MAIN_BRANCH.to_owned(),
            },
        ],
    }
}

pub(crate) fn remove_refs_body(table: &Table, refs: &[String]) -> CommitBody {
    let uuid = table.metadata().uuid();
    CommitBody {
        requirements: vec![TableRequirement::UuidMatch { uuid }],
        updates: refs
            .iter()
            .map(|name| TableUpdate::RemoveSnapshotRef {
                ref_name: name.clone(),
            })
            .collect(),
    }
}

const REBUILD_TAG_PREFIX: &str = "stair-rebuild-";

/// `stair-rebuild-*` tags beyond the newest `keep`, oldest snapshot id first.
pub fn stale_rebuild_tags(table: &Table, keep: usize) -> Vec<String> {
    let Ok(value) = serde_json::to_value(table.metadata()) else {
        return Vec::new();
    };
    let Some(refs) = value.get("refs").and_then(serde_json::Value::as_object) else {
        return Vec::new();
    };
    let mut tagged = Vec::new();
    for (name, reference) in refs {
        if !name.starts_with(REBUILD_TAG_PREFIX) {
            continue;
        }
        let Some(id) = reference
            .get("snapshot-id")
            .and_then(serde_json::Value::as_i64)
        else {
            continue;
        };
        let is_tag = reference
            .get("type")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|kind| kind == "tag");
        if !is_tag {
            continue;
        }
        tagged.push((id, name.clone()));
    }
    tagged.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    tagged
        .into_iter()
        .skip(keep)
        .map(|(_, name)| name)
        .collect()
}

/// Tag already names `expected_snapshot` and `main` is gone.
pub(crate) fn already_reset(table: &Table, expected_snapshot: i64, tag: &str) -> bool {
    let metadata = table.metadata();
    if metadata.current_snapshot_id().is_some() {
        return false;
    }
    if metadata.snapshot_for_ref(MAIN_BRANCH).is_some() {
        return false;
    }
    metadata
        .snapshot_for_ref(tag)
        .is_some_and(|snapshot| snapshot.snapshot_id() == expected_snapshot)
}

fn table_url(uri: &str, prefix: Option<&str>, ident: &TableIdent) -> String {
    let mut url = format!("{uri}/v1");
    if let Some(prefix) = prefix {
        url.push('/');
        url.push_str(prefix.trim_matches('/'));
    }
    url.push_str("/namespaces/");
    url.push_str(&ident.namespace().to_url_string());
    url.push_str("/tables/");
    url.push_str(ident.name());
    url
}

fn config_ident() -> TableIdent {
    TableIdent::new(
        NamespaceIdent::new("catalog".to_owned()),
        "config".to_owned(),
    )
}

fn http_transport(err: reqwest::Error) -> IcebergError {
    let retry = if err.is_timeout() || err.is_connect() {
        RetryHint::Retryable
    } else {
        RetryHint::Permanent
    };
    IcebergError::Catalog {
        kind: "Unexpected",
        retry_hint: retry,
        message: "http".to_owned(),
        source: Some(Box::new(err)),
    }
}

fn classify_status(status: u16, body: &str, ident: &TableIdent) -> IcebergError {
    if message_is_expired_credentials(body) {
        return IcebergError::ExpiredCredentials;
    }
    match status {
        404 => IcebergError::TableNotFound {
            ident: ident.to_string(),
        },
        409 => IcebergError::CommitConflict,
        500..=599 => IcebergError::Catalog {
            kind: "Unexpected",
            retry_hint: RetryHint::Retryable,
            message: format!("http {status}"),
            source: None,
        },
        _ => IcebergError::Catalog {
            kind: "Unexpected",
            retry_hint: RetryHint::Permanent,
            message: format!("http {status}"),
            source: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use iceberg::io::FileIO;
    use iceberg::spec::{
        NestedField, Operation, PrimitiveType, Schema, Snapshot, SortOrder, Summary,
        TableMetadataBuilder, Type, UnboundPartitionSpec,
    };
    use iceberg::{NamespaceIdent, TableIdent};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::secret::SecretSource;

    fn test_runtime() -> iceberg::Runtime {
        static TOKIO: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
        let tokio = TOKIO.get_or_init(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
        });
        iceberg::Runtime::new(tokio)
    }

    fn ident() -> TableIdent {
        TableIdent::new(NamespaceIdent::new("acme".to_owned()), "orders".to_owned())
    }

    fn snap(id: i64) -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(id)
            .with_sequence_number(id)
            .with_timestamp_ms(1_900_000_000_000)
            .with_manifest_list(format!("memory://snap-{id}.avro"))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(0)
            .build()
    }

    fn table_with(main: Option<i64>, tag: Option<(&str, i64)>) -> Table {
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .expect("schema");
        let mut metadata = TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            "s3://warehouse/acme/orders".to_owned(),
            iceberg::spec::FormatVersion::V2,
            HashMap::new(),
        )
        .expect("builder")
        .build()
        .expect("metadata")
        .metadata;
        let mut ids = Vec::new();
        if let Some(id) = main {
            ids.push(id);
        }
        if let Some((_, id)) = tag
            && !ids.contains(&id)
        {
            ids.push(id);
        }
        for id in ids {
            metadata = metadata
                .into_builder(None)
                .add_snapshot(snap(id))
                .expect("add")
                .build()
                .expect("rebuild")
                .metadata;
        }
        let mut builder = metadata.into_builder(None);
        if let Some(id) = main {
            builder = builder
                .set_ref(
                    MAIN_BRANCH,
                    SnapshotReference::new(id, SnapshotRetention::branch(None, None, None)),
                )
                .expect("main");
        }
        if let Some((name, id)) = tag {
            builder = builder
                .set_ref(
                    name,
                    SnapshotReference::new(
                        id,
                        SnapshotRetention::Tag {
                            max_ref_age_ms: None,
                        },
                    ),
                )
                .expect("tag");
        }
        let metadata = builder.build().expect("refs").metadata;
        let runtime = {
            static TOKIO: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
            let tokio = TOKIO.get_or_init(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("runtime")
            });
            iceberg::Runtime::new(tokio)
        };
        Table::builder()
            .file_io(FileIO::new_with_memory())
            .metadata(metadata)
            .identifier(ident())
            .runtime(runtime)
            .build()
            .expect("table")
    }

    #[test]
    fn reset_body_is_uuid_main_assert_then_tag_and_remove_main() {
        const SNAPSHOT: i64 = 42;
        let tag = format!("stair-rebuild-{SNAPSHOT}");
        let table = table_with(Some(SNAPSHOT), None);
        let body = reset_commit_body(&table, SNAPSHOT, &tag);
        let value = serde_json::to_value(&body).expect("json");
        let requirements = value["requirements"].as_array().expect("requirements");
        assert_eq!(requirements.len(), 2);
        assert_eq!(requirements[0]["type"], "assert-table-uuid");
        assert_eq!(requirements[0]["uuid"], table.metadata().uuid().to_string());
        assert_eq!(requirements[1]["type"], "assert-ref-snapshot-id");
        assert_eq!(requirements[1]["ref"], "main");
        assert_eq!(requirements[1]["snapshot-id"], SNAPSHOT);
        let updates = value["updates"].as_array().expect("updates");
        assert_eq!(updates.len(), 2, "{updates:?}");
        assert_eq!(updates[0]["action"], "set-snapshot-ref");
        assert_eq!(updates[0]["ref-name"], tag);
        assert_eq!(updates[0]["type"], "tag");
        assert_eq!(updates[0]["snapshot-id"], SNAPSHOT);
        assert_eq!(updates[1]["action"], "remove-snapshot-ref");
        assert_eq!(updates[1]["ref-name"], "main");
        let dumped = value.to_string();
        assert!(!dumped.contains("add-schema"), "{dumped}");
        assert!(!dumped.contains("data-file"), "{dumped}");
    }

    #[test]
    fn stale_rebuild_tags_keep_the_newest_n() {
        let table = table_with(None, Some(("stair-rebuild-1", 1)));
        let mut metadata = table.metadata().clone();
        for (name, id) in [("stair-rebuild-2", 2_i64), ("stair-rebuild-3", 3_i64)] {
            metadata = metadata
                .into_builder(None)
                .add_snapshot(snap(id))
                .expect("add")
                .set_ref(
                    name,
                    SnapshotReference::new(
                        id,
                        SnapshotRetention::Tag {
                            max_ref_age_ms: None,
                        },
                    ),
                )
                .expect("tag")
                .build()
                .expect("build")
                .metadata;
        }
        let table = Table::builder()
            .file_io(FileIO::new_with_memory())
            .metadata(metadata)
            .identifier(ident())
            .runtime(test_runtime())
            .build()
            .expect("table");
        assert_eq!(
            stale_rebuild_tags(&table, 1),
            vec!["stair-rebuild-2".to_owned(), "stair-rebuild-1".to_owned()]
        );
    }

    #[test]
    fn already_reset_when_tag_points_at_snapshot_and_main_is_gone() {
        const SNAPSHOT: i64 = 7;
        let tag = format!("stair-rebuild-{SNAPSHOT}");
        let reset = table_with(None, Some((&tag, SNAPSHOT)));
        assert!(already_reset(&reset, SNAPSHOT, &tag));
        let live = table_with(Some(SNAPSHOT), Some((&tag, SNAPSHOT)));
        assert!(!already_reset(&live, SNAPSHOT, &tag));
    }

    #[test]
    fn already_reset_does_not_plan_a_second_commit() {
        const SNAPSHOT: i64 = 7;
        let tag = format!("stair-rebuild-{SNAPSHOT}");
        let reset = table_with(None, Some((&tag, SNAPSHOT)));
        assert!(reset_commit(&reset, SNAPSHOT, &tag).is_none());
        let live = table_with(Some(SNAPSHOT), None);
        assert!(reset_commit(&live, SNAPSHOT, &tag).is_some());
    }

    #[test]
    fn conflict_status_is_retryable_commit_conflict() {
        let err = classify_status(409, "requirement failed", &ident());
        assert!(matches!(err, IcebergError::CommitConflict));
        assert_eq!(err.retry_hint(), RetryHint::Retryable);
    }

    #[tokio::test]
    async fn oauth_commit_bearer_is_the_exchanged_access_token() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let token = "access-token-v48";
        tokio::spawn(async move {
            serve_oauth_then_commit(listener, token).await;
        });

        let http = CommitHttp {
            client: reqwest::Client::builder().build().expect("client"),
            uri: format!("http://{addr}"),
            warehouse: "wh".to_owned(),
            auth: CommitAuth::OAuth {
                client_id: Some("client".to_owned()),
                client_secret: Secret::new("secret".to_owned()),
                scope: None,
                token_url: format!("http://{addr}/v1/oauth/tokens"),
            },
        };
        let table = table_with(Some(1), None);
        let body = reset_commit_body(&table, 1, "stair-rebuild-1");
        http.post_commit(&ident(), &body).await.expect("commit");
    }

    async fn serve_oauth_then_commit(listener: TcpListener, token: &str) {
        let (mut sock, _) = listener.accept().await.expect("token accept");
        let head = read_http(&mut sock).await;
        assert!(head.contains("grant_type=client_credentials"), "{head}");
        assert!(head.contains("client_id=client"), "{head}");
        assert!(head.contains("client_secret=secret"), "{head}");
        assert!(head.contains("scope=catalog"), "{head}");
        let body = format!(r#"{{"access_token":"{token}","token_type":"bearer"}}"#);
        write_http(&mut sock, 200, "application/json", &body).await;

        let (mut sock, _) = listener.accept().await.expect("config accept");
        let head = read_http(&mut sock).await;
        assert!(
            head.to_ascii_lowercase()
                .contains(&format!("authorization: bearer {token}")),
            "{head}"
        );
        write_http(
            &mut sock,
            200,
            "application/json",
            r#"{"overrides":{},"defaults":{}}"#,
        )
        .await;

        let (mut sock, _) = listener.accept().await.expect("commit accept");
        let head = read_http(&mut sock).await;
        assert!(
            head.to_ascii_lowercase()
                .contains(&format!("authorization: bearer {token}")),
            "{head}"
        );
        assert!(head.contains("assert-ref-snapshot-id"), "{head}");
        write_http(&mut sock, 200, "application/json", "{}").await;
    }

    async fn read_http(sock: &mut tokio::net::TcpStream) -> String {
        let mut buf = vec![0_u8; 8192];
        let n = sock.read(&mut buf).await.expect("read");
        String::from_utf8_lossy(&buf[..n]).into_owned()
    }

    async fn write_http(sock: &mut tokio::net::TcpStream, status: u16, content: &str, body: &str) {
        let resp = format!(
            "HTTP/1.1 {status} OK\r\ncontent-type: {content}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        sock.write_all(resp.as_bytes()).await.expect("write");
        let _ = sock.shutdown().await;
    }

    fn anonymous_source() -> SecretSource {
        SecretSource::from_env()
    }

    #[test]
    fn anonymous_auth_is_direct() {
        let config = IcebergConfig::new(
            "http://lakekeeper:8181/catalog",
            "wh",
            super::super::ids::CatalogName::new("cat"),
            IcebergAuth::Anonymous,
            super::super::config::S3Storage {
                region: None,
                endpoint: None,
                path_style: false,
                credentials: None,
            },
        )
        .expect("config");
        let auth = commit_auth(&config, &anonymous_source()).expect("auth");
        assert!(matches!(auth, CommitAuth::Anonymous));
    }
}
