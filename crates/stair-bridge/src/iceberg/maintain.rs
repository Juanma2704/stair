// SPDX-License-Identifier: Apache-2.0
//! Maintenance and grant verbs. Behind `feature = "iceberg"`.
//!
//! The bridge runs operations. It never plans, compares `W` or retries
//! (P12.37 PD1). The caller owns the schedule.

use std::time::Duration;

use iceberg::NamespaceIdent;
use iceberg::actions::RemoveOrphanFilesAction;
use iceberg::table::Table;
use serde::Deserialize;
use serde_json::json;

use super::catalog::IcebergCatalog;
use super::error::IcebergError;
use crate::retry::RetryHint;

/// No caller can delete a file younger than this (D-IC7). A young file may be
/// a writer's output whose commit has not landed yet.
pub const ORPHAN_AGE_FLOOR: Duration = Duration::from_secs(24 * 60 * 60);

/// Path segment Lakekeeper serves the Iceberg REST API under. The management
/// API sits beside it, at the host root.
const CATALOG_SEGMENT: &str = "/catalog";

/// A Lakekeeper user id, for example `oidc~alice`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrincipalId(String);

impl PrincipalId {
    /// Wrap a Lakekeeper user id.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Borrow the id.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Deserialize)]
struct NamespaceResponse {
    #[serde(rename = "namespace-uuid")]
    namespace_uuid: Option<String>,
}

/// `max(min_age, ORPHAN_AGE_FLOOR)`.
fn orphan_cutoff(min_age: Duration) -> Duration {
    min_age.max(ORPHAN_AGE_FLOOR)
}

/// Management API base for a catalog URI that ends in `/catalog`.
fn management_base(uri: &str) -> &str {
    uri.strip_suffix(CATALOG_SEGMENT).unwrap_or(uri)
}

/// 8-4-4-4-12 hex. The value goes into a URL path, so it is parsed once here.
fn is_uuid(value: &str) -> bool {
    let groups: Vec<&str> = value.split('-').collect();
    let lens = [8, 4, 4, 4, 12];
    groups.len() == lens.len()
        && groups
            .iter()
            .zip(lens)
            .all(|(g, len)| g.len() == len && g.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn http_error(retry_hint: RetryHint, message: String) -> IcebergError {
    IcebergError::Catalog {
        kind: "Unexpected",
        retry_hint,
        message,
        source: None,
    }
}

fn status_error(what: &str, status: u16) -> IcebergError {
    let hint = if status >= 500 || status == 429 {
        RetryHint::Retryable
    } else {
        RetryHint::Permanent
    };
    http_error(hint, format!("{what}: status {status}"))
}

fn transport_error(err: &reqwest::Error) -> IcebergError {
    let hint = if err.is_timeout() || err.is_connect() {
        RetryHint::Retryable
    } else {
        RetryHint::Permanent
    };
    http_error(hint, "grant request failed".to_owned())
}

impl IcebergCatalog {
    /// Deletes files no kept snapshot references and older than
    /// `max(min_age, ORPHAN_AGE_FLOOR)`. Returns how many it deleted.
    ///
    /// # Errors
    ///
    /// Classified [`IcebergError`].
    pub async fn remove_orphan_files(
        &self,
        table: &Table,
        min_age: Duration,
    ) -> Result<u64, IcebergError> {
        let deleted = RemoveOrphanFilesAction::new(table.clone())
            .older_than(orphan_cutoff(min_age))
            .execute()
            .await?;
        Ok(deleted.len() as u64)
    }

    /// Writes the org's two namespace grants (idempotent): `writer` gets
    /// create, modify and select; `reader` gets select. Admin principal only.
    ///
    /// Lakekeeper's stable permissions API takes the namespace's UUID, read
    /// from the REST catalog with `returnUuid=true`.
    ///
    /// # Errors
    ///
    /// [`IcebergError::NamespaceNotFound`] if the catalog does not know `ns`
    /// or answers no UUID. Any non-2xx management answer is an `Err`.
    pub async fn grant_namespace(
        &self,
        ns: &NamespaceIdent,
        writer: &PrincipalId,
        reader: &PrincipalId,
    ) -> Result<(), IcebergError> {
        let http = &self.http;
        let bearer = http.bearer().await?;
        let prefix = http.prefix(bearer.as_deref()).await?;
        let mut namespace_url = format!("{}/v1", http.uri);
        if let Some(prefix) = prefix {
            namespace_url.push('/');
            namespace_url.push_str(prefix.trim_matches('/'));
        }
        namespace_url.push_str("/namespaces/");
        namespace_url.push_str(&ns.to_url_string());

        let mut get = http
            .client
            .get(&namespace_url)
            .query(&[("returnUuid", "true")]);
        if let Some(token) = bearer.as_deref() {
            get = get.bearer_auth(token);
        }
        let response = get.send().await.map_err(|e| transport_error(&e))?;
        let status = response.status();
        if !status.is_success() {
            return Err(status_error("namespace lookup", status.as_u16()));
        }
        let body: NamespaceResponse = response.json().await.map_err(|e| transport_error(&e))?;
        let uuid = body
            .namespace_uuid
            .filter(|value| is_uuid(value))
            .ok_or_else(|| IcebergError::NamespaceNotFound { ns: ns.to_string() })?;

        let writes = [
            json!({ "type": "create", "user": writer.as_str() }),
            json!({ "type": "modify", "user": writer.as_str() }),
            json!({ "type": "select", "user": writer.as_str() }),
            json!({ "type": "select", "user": reader.as_str() }),
        ];
        let url = format!(
            "{}/management/v1/permissions/namespace/{uuid}/assignments",
            management_base(&http.uri)
        );
        let send = |writes: &[serde_json::Value]| {
            let mut post = http.client.post(&url).json(&json!({ "writes": writes }));
            if let Some(token) = bearer.as_deref() {
                post = post.bearer_auth(token);
            }
            async move {
                let response = post.send().await.map_err(|e| transport_error(&e))?;
                Ok::<_, IcebergError>(response.status())
            }
        };
        let status = send(&writes).await?;
        if status.is_success() {
            return Ok(());
        }
        if status != reqwest::StatusCode::CONFLICT {
            return Err(status_error("namespace grant", status.as_u16()));
        }
        // Lakekeeper refuses the whole batch when one tuple exists already (409). Send them one
        // by one so a repeat, or a partly granted namespace, still ends fully granted.
        for write in &writes {
            let status = send(std::slice::from_ref(write)).await?;
            if !status.is_success() && status != reqwest::StatusCode::CONFLICT {
                return Err(status_error("namespace grant", status.as_u16()));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType, Schema,
        Struct, Type,
    };
    use iceberg::{Catalog, CatalogBuilder, TableCreation};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::iceberg::config::{IcebergAuth, IcebergConfig};
    use crate::iceberg::ids::CatalogName;
    use crate::s3::S3Storage;
    use crate::secret::SecretSource;
    use iceberg::transaction::ApplyTransactionAction;
    use std::time::UNIX_EPOCH;

    const NAMESPACE_UUID: &str = "0b9c7a3e-5d1f-4c2a-9e8b-1a2b3c4d5e6f";

    fn config(uri: &str) -> IcebergConfig {
        IcebergConfig::new(
            uri,
            "wh",
            CatalogName::new("test"),
            IcebergAuth::Anonymous,
            S3Storage {
                region: None,
                endpoint: None,
                path_style: false,
                credentials: None,
            },
        )
        .expect("config")
    }

    async fn memory_catalog(uri: &str) -> (IcebergCatalog, Arc<dyn Catalog>) {
        let memory = MemoryCatalogBuilder::default()
            .load(
                "memory",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    "memory://wh".to_owned(),
                )]),
            )
            .await
            .expect("memory catalog");
        let memory: Arc<dyn Catalog> = Arc::new(memory);
        let catalog = IcebergCatalog::from_catalog(
            Arc::clone(&memory),
            &config(uri),
            &SecretSource::from_env(),
        )
        .expect("catalog");
        (catalog, memory)
    }

    async fn table_with_snapshots(
        catalog: &IcebergCatalog,
        memory: &Arc<dyn Catalog>,
        n: usize,
    ) -> Table {
        let ns = NamespaceIdent::new("ns".to_owned());
        memory
            .create_namespace(&ns, HashMap::new())
            .await
            .expect("namespace");
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .expect("schema");
        let mut table = memory
            .create_table(
                &ns,
                TableCreation::builder()
                    .name("t".to_owned())
                    .schema(schema)
                    .build(),
            )
            .await
            .expect("table");
        for i in 0..n {
            let file = DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(format!("memory://wh/f{i}"))
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(10)
                .record_count(1)
                .partition(Struct::empty())
                .partition_spec_id(0)
                .build()
                .expect("file");
            table = catalog
                .commit(&table, |tx| {
                    Ok(tx.fast_append().add_data_files(vec![file]).apply(tx)?)
                })
                .await
                .expect("append");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        table
    }

    fn snapshot_count(table: &Table) -> usize {
        table.metadata().snapshots().count()
    }

    #[test]
    fn iceberg_maintain_orphan_cutoff_never_goes_below_the_floor() {
        let hour = Duration::from_secs(3600);
        assert_eq!(orphan_cutoff(Duration::ZERO), ORPHAN_AGE_FLOOR);
        assert_eq!(
            orphan_cutoff(23 * hour + Duration::from_secs(59 * 60)),
            ORPHAN_AGE_FLOOR
        );
        assert_eq!(orphan_cutoff(ORPHAN_AGE_FLOOR), ORPHAN_AGE_FLOOR);
        assert_eq!(orphan_cutoff(48 * hour), 48 * hour);
    }

    #[tokio::test]
    async fn iceberg_maintain_expire_keeps_head_and_drops_only_older() {
        let (catalog, memory) = memory_catalog("http://127.0.0.1:1").await;
        let table = table_with_snapshots(&catalog, &memory, 3).await;
        let times: Vec<i64> = table
            .metadata()
            .snapshots()
            .map(|s| s.timestamp_ms())
            .collect();
        let at = |ms: i64| UNIX_EPOCH + Duration::from_millis(u64::try_from(ms).expect("ms"));
        let oldest = *times.iter().min().expect("min");
        let newest = *times.iter().max().expect("max");

        let before_all = catalog
            .expire_snapshots(&table, at(oldest))
            .await
            .expect("before");
        assert_eq!(
            snapshot_count(&before_all),
            3,
            "older_than before the oldest keeps all"
        );

        let mut sorted = times.clone();
        sorted.sort_unstable();
        let between = catalog
            .expire_snapshots(&table, at(sorted[1]))
            .await
            .expect("between");
        assert_eq!(snapshot_count(&between), 2, "only the older one goes");

        let after_all = catalog
            .expire_snapshots(&table, at(newest + 1_000))
            .await
            .expect("after");
        assert_eq!(snapshot_count(&after_all), 1, "the head survives");
        assert_eq!(
            after_all.metadata().current_snapshot_id(),
            table.metadata().current_snapshot_id()
        );
    }

    #[tokio::test]
    async fn iceberg_maintain_orphan_removal_never_lists_a_young_file() {
        let (catalog, memory) = memory_catalog("http://127.0.0.1:1").await;
        let table = table_with_snapshots(&catalog, &memory, 1).await;
        let out = table
            .file_io()
            .new_output(format!(
                "{}/data/orphan.parquet",
                table.metadata().location()
            ))
            .expect("out");
        out.write(bytes::Bytes::from_static(b"x"))
            .await
            .expect("write");

        let deleted = catalog
            .remove_orphan_files(&table, Duration::ZERO)
            .await
            .expect("remove");

        assert_eq!(deleted, 0, "a file younger than the floor is never deleted");
        assert!(out.exists().await.expect("exists"));
    }

    type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

    async fn stub(namespace_status: u16, grant_status: u16) -> (String, Seen) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let seen: Seen = Arc::default();
        let log = Arc::clone(&seen);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let mut buf = vec![0_u8; 8192];
                let mut len = 0;
                loop {
                    let n = sock.read(&mut buf[len..]).await.unwrap_or(0);
                    len += n;
                    let text = String::from_utf8_lossy(&buf[..len]).into_owned();
                    let Some((head, body)) = text.split_once("\r\n\r\n") else {
                        if n == 0 {
                            break;
                        }
                        continue;
                    };
                    let want = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                        })
                        .unwrap_or(0);
                    if body.len() < want && n != 0 {
                        continue;
                    }
                    let mut first = head.lines().next().unwrap_or("").split(' ');
                    let method = first.next().unwrap_or("").to_owned();
                    let path = first.next().unwrap_or("").to_owned();
                    log.lock()
                        .expect("lock")
                        .push((method.clone(), path.clone(), body.to_owned()));
                    let (status, payload) = if path.starts_with("/catalog/v1/config") {
                        (200, r#"{"overrides":{},"defaults":{}}"#.to_owned())
                    } else if path.starts_with("/catalog/v1/namespaces/") {
                        (
                            namespace_status,
                            format!(
                                r#"{{"namespace":["org"],"namespace-uuid":"{NAMESPACE_UUID}"}}"#
                            ),
                        )
                    } else {
                        (grant_status, String::new())
                    };
                    let reply = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
                        payload.len()
                    );
                    let _ = sock.write_all(reply.as_bytes()).await;
                    break;
                }
            }
        });
        (format!("http://{addr}/catalog"), seen)
    }

    fn grants(seen: &Seen) -> Vec<serde_json::Value> {
        seen.lock()
            .expect("lock")
            .iter()
            .filter(|(m, p, _)| m == "POST" && p.contains("/management/v1/permissions/namespace/"))
            .map(|(_, _, body)| serde_json::from_str(body).expect("json"))
            .collect()
    }

    #[tokio::test]
    async fn iceberg_grant_posts_exactly_the_writer_and_reader_assignments() {
        let (uri, seen) = stub(200, 204).await;
        let (catalog, _) = memory_catalog(&uri).await;
        let ns = NamespaceIdent::new("org".to_owned());
        let (writer, reader) = (PrincipalId::new("oidc~w"), PrincipalId::new("oidc~r"));

        catalog
            .grant_namespace(&ns, &writer, &reader)
            .await
            .expect("grant");
        catalog
            .grant_namespace(&ns, &writer, &reader)
            .await
            .expect("repeat");

        let bodies = grants(&seen);
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0], bodies[1], "a repeat sends the same body");
        assert_eq!(
            bodies[0],
            json!({"writes":[
                {"type":"create","user":"oidc~w"},
                {"type":"modify","user":"oidc~w"},
                {"type":"select","user":"oidc~w"},
                {"type":"select","user":"oidc~r"},
            ]})
        );
        let posted = seen.lock().expect("lock");
        let (_, path, _) = posted.iter().find(|(m, _, _)| m == "POST").expect("post");
        assert_eq!(
            path,
            &format!("/management/v1/permissions/namespace/{NAMESPACE_UUID}/assignments")
        );
    }

    #[tokio::test]
    async fn iceberg_grant_treats_an_existing_assignment_as_granted() {
        let (uri, seen) = stub(200, 409).await;
        let (catalog, _) = memory_catalog(&uri).await;
        let ns = NamespaceIdent::new("org".to_owned());
        catalog
            .grant_namespace(&ns, &PrincipalId::new("w"), &PrincipalId::new("r"))
            .await
            .expect("a 409 is already granted");
        assert_eq!(grants(&seen).len(), 5, "the batch, then each assignment");
    }

    #[tokio::test]
    async fn iceberg_grant_returns_err_on_4xx_and_5xx() {
        for status in [403_u16, 500] {
            let (uri, _) = stub(200, status).await;
            let (catalog, _) = memory_catalog(&uri).await;
            let ns = NamespaceIdent::new("org".to_owned());
            let result = catalog
                .grant_namespace(&ns, &PrincipalId::new("w"), &PrincipalId::new("r"))
                .await;
            assert!(result.is_err(), "status {status} must be an error");
        }
    }

    #[tokio::test]
    async fn iceberg_grant_never_gives_the_reader_create_or_modify() {
        let (uri, seen) = stub(200, 204).await;
        let (catalog, _) = memory_catalog(&uri).await;
        let ns = NamespaceIdent::new("org".to_owned());
        catalog
            .grant_namespace(&ns, &PrincipalId::new("w"), &PrincipalId::new("r"))
            .await
            .expect("grant");
        let body = &grants(&seen)[0];
        let reader_rights: Vec<&str> = body["writes"]
            .as_array()
            .expect("writes")
            .iter()
            .filter(|a| a["user"] == "r")
            .map(|a| a["type"].as_str().expect("type"))
            .collect();
        assert_eq!(reader_rights, ["select"]);
    }

    #[test]
    fn iceberg_grant_namespace_uuid_is_parsed_before_it_reaches_a_url() {
        assert!(is_uuid(NAMESPACE_UUID));
        assert!(!is_uuid("../../x"));
        assert!(!is_uuid("0b9c7a3e-5d1f-4c2a-9e8b-1a2b3c4d5e6f/x"));
        assert_eq!(management_base("http://h:8181/catalog"), "http://h:8181");
    }
}
