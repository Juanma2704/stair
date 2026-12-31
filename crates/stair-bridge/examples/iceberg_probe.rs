// SPDX-License-Identifier: Apache-2.0
//! Measure whether compose Lakekeeper vends S3 keys, and where they land.
//!
//! Loads one table twice: (a) [`IcebergCatalog`] as shipped (no delegation
//! header), (b) `RestCatalogBuilder::with_client` with default
//! `X-Iceberg-Access-Delegation: vended-credentials`. Prints load success and
//! which of flat `config` / `storage_credentials` / static keys / ambient env
//! carried S3 credential *names*. Never prints secret values.
//!
//! ```text
//! cargo run -p stair-bridge --features iceberg --example iceberg_probe
//! ```

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use iceberg::{Catalog, CatalogBuilder};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;
use stair_bridge::{
    CatalogName, IcebergAuth, IcebergCatalog, IcebergConfig, NamespaceIdent, S3Keys, S3Storage,
    Secret, SecretRef, SecretSource, TableIdent, parse_namespace, parse_table_ref,
};

const URI_ENV: &str = "STAIR_ICEBERG_URI";
const WAREHOUSE_ENV: &str = "STAIR_ICEBERG_WAREHOUSE";
const CATALOG_NAME_ENV: &str = "STAIR_ICEBERG_CATALOG_NAME";
const NAMESPACE_ENV: &str = "STAIR_ICEBERG_NAMESPACE";
const TABLE_ENV: &str = "STAIR_ICEBERG_TABLE";
const TOKEN_ENV: &str = "STAIR_ICEBERG_TOKEN";
const S3_ENDPOINT_ENV: &str = "STAIR_ICEBERG_S3_ENDPOINT";
const S3_REGION_ENV: &str = "STAIR_ICEBERG_S3_REGION";
const S3_ACCESS_KEY_ENV: &str = "STAIR_ICEBERG_S3_ACCESS_KEY_ID";
const S3_SECRET_KEY_ENV: &str = "STAIR_ICEBERG_S3_SECRET_ACCESS_KEY";

const DEFAULT_WAREHOUSE: &str = "stair-engine-warehouse";
const DEFAULT_CATALOG_NAME: &str = "stair-engine";
const DEFAULT_NAMESPACE: &str = "staging";

const DELEGATION_HEADER: &str = "X-Iceberg-Access-Delegation";
const DELEGATION_VALUE: &str = "vended-credentials";

const S3_CRED_KEYS: &[&str] = &[
    "s3.access-key-id",
    "s3.secret-access-key",
    "s3.session-token",
];

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();

    let Some(uri) = env_nonempty(URI_ENV) else {
        print_not_run("STAIR_ICEBERG_URI unset (no Lakekeeper stack reachable)");
        return Ok(());
    };

    let config = config_from_env(&uri)?;
    let secrets = SecretSource::from_env();
    let static_keys = config.storage.credentials.is_some();
    let ambient = ambient_s3_env_names();

    println!("iceberg_probe");
    println!(
        "  uri_set=true warehouse={} catalog={}",
        config.warehouse, config.catalog_name
    );
    println!("  local_static_s3_keys={static_keys}");
    println!("  ambient_env_key_names={ambient:?}");

    let catalog = match IcebergCatalog::connect(&config, &secrets).await {
        Ok(catalog) => catalog,
        Err(err) => {
            print_not_run(&format!("IcebergCatalog::connect failed: {err}"));
            return Ok(());
        }
    };

    let ns = seeded_namespace()?;
    let ident = match populated_table(&catalog, &ns).await {
        Ok(ident) => ident,
        Err(err) => {
            print_not_run(&format!("no table to load: {err}"));
            return Ok(());
        }
    };
    println!("  table={ident}");

    let shipped = probe_shipped(&catalog, &ident).await;
    let delegated = probe_delegated(&config, &secrets, &ident).await;

    let inspect_plain = inspect_load_json(&config, &secrets, &ident, false).await;
    let inspect_header = inspect_load_json(&config, &secrets, &ident, true).await;

    print_arm("a_shipped_no_header", &shipped, &inspect_plain);
    print_arm("b_delegation_header", &delegated, &inspect_header);

    let outcome = classify_outcome(&inspect_plain, &inspect_header);
    println!("d8_outcome={outcome}");
    println!(
        "p4.3={}",
        match outcome {
            "keys_in_flat_config_with_header" => {
                "a Vended variant becomes cheap; propose it in P4.3, not P4.1"
            }
            "keys_only_in_storage_credentials" => {
                "vending is unreachable from Apache 0.10 without patching; static stays"
            }
            "no_header_no_keys" => "confirms D8; Stair-owned static/ambient S3 stays",
            _ => "see arm details; do not infer from release notes",
        }
    );
    Ok(())
}

fn print_not_run(reason: &str) {
    println!("iceberg_probe");
    println!("  result=not_run");
    println!("  reason={reason}");
    println!("d8_outcome=not_run");
}

struct LoadArm {
    ok: bool,
    error: Option<String>,
}

struct CredInspect {
    ok: bool,
    error: Option<String>,
    config_keys: Vec<String>,
    config_s3_creds: Vec<String>,
    storage_credential_prefixes: usize,
    storage_s3_creds: Vec<String>,
}

fn print_arm(name: &str, load: &LoadArm, inspect: &Result<CredInspect>) {
    println!("{name}:");
    println!("  load_ok={}", load.ok);
    if let Some(err) = &load.error {
        println!("  load_error={err}");
    }
    match inspect {
        Ok(found) => {
            println!("  rest_ok={}", found.ok);
            if let Some(err) = &found.error {
                println!("  rest_error={err}");
            }
            println!("  config_key_names={:?}", found.config_keys);
            println!("  config_s3_cred_names={:?}", found.config_s3_creds);
            println!(
                "  storage_credentials_entries={}",
                found.storage_credential_prefixes
            );
            println!(
                "  storage_credentials_s3_cred_names={:?}",
                found.storage_s3_creds
            );
        }
        Err(err) => println!("  rest_error={err:#}"),
    }
}

fn classify_outcome(
    without_header: &Result<CredInspect>,
    with_header: &Result<CredInspect>,
) -> &'static str {
    let Ok(with) = with_header else {
        return "not_run";
    };
    let Ok(without) = without_header else {
        return "not_run";
    };
    if !with.ok || !without.ok {
        return "not_run";
    }
    if !with.config_s3_creds.is_empty() {
        return "keys_in_flat_config_with_header";
    }
    if !with.storage_s3_creds.is_empty() {
        return "keys_only_in_storage_credentials";
    }
    if without.config_s3_creds.is_empty() && without.storage_s3_creds.is_empty() {
        return "no_header_no_keys";
    }
    "no_header_no_keys"
}

async fn probe_shipped(catalog: &IcebergCatalog, ident: &TableIdent) -> LoadArm {
    match catalog.load_table(ident).await {
        Ok(_) => LoadArm {
            ok: true,
            error: None,
        },
        Err(err) => LoadArm {
            ok: false,
            error: Some(err.to_string()),
        },
    }
}

async fn probe_delegated(
    config: &IcebergConfig,
    secrets: &SecretSource,
    ident: &TableIdent,
) -> LoadArm {
    match load_with_delegation(config, secrets, ident).await {
        Ok(()) => LoadArm {
            ok: true,
            error: None,
        },
        Err(err) => LoadArm {
            ok: false,
            error: Some(err.to_string()),
        },
    }
}

async fn load_with_delegation(
    config: &IcebergConfig,
    secrets: &SecretSource,
    ident: &TableIdent,
) -> Result<()> {
    let client = delegation_client()?;
    let props = catalog_props(config, secrets)?;
    let catalog = RestCatalogBuilder::default()
        .with_client(client)
        .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))
        .load(config.catalog_name.as_str(), props)
        .await
        .map_err(|err| anyhow!("rest catalog load: {err}"))?;
    catalog
        .load_table(ident)
        .await
        .map(|_| ())
        .map_err(|err| anyhow!("{err}"))
}

fn delegation_client() -> Result<reqwest::Client> {
    let mut headers = HeaderMap::new();
    let name =
        HeaderName::from_bytes(DELEGATION_HEADER.as_bytes()).context("delegation header name")?;
    let value = HeaderValue::from_static(DELEGATION_VALUE);
    headers.insert(name, value);
    reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .context("reqwest client")
}

fn catalog_props(
    config: &IcebergConfig,
    secrets: &SecretSource,
) -> Result<HashMap<String, String>> {
    let auth_secret = resolve_auth_secret(config, secrets)?;
    let (s3_access, s3_secret) = match &config.storage.credentials {
        Some(keys) => (
            Some(resolve_secret(secrets, &keys.access_key_id)?),
            Some(resolve_secret(secrets, &keys.secret_access_key)?),
        ),
        None => (None, None),
    };
    let s3_pair = match (&s3_access, &s3_secret) {
        (Some(access), Some(secret)) => Some((access.expose().as_str(), secret.expose().as_str())),
        _ => None,
    };
    Ok(config.catalog_props(auth_secret.as_ref().map(|s| s.expose().as_str()), s3_pair))
}

async fn inspect_load_json(
    config: &IcebergConfig,
    secrets: &SecretSource,
    ident: &TableIdent,
    with_header: bool,
) -> Result<CredInspect> {
    let mut builder = reqwest::Client::builder();
    if with_header {
        let mut headers = HeaderMap::new();
        let name = HeaderName::from_bytes(DELEGATION_HEADER.as_bytes())
            .context("delegation header name")?;
        headers.insert(name, HeaderValue::from_static(DELEGATION_VALUE));
        builder = builder.default_headers(headers);
    }
    let client = builder.build().context("inspect client")?;

    let mut config_req = client
        .get(format!("{}/v1/config", config.uri))
        .query(&[("warehouse", config.warehouse.as_str())]);
    if let Some(token) = bearer_token(config, secrets)? {
        config_req = config_req.bearer_auth(token.expose());
    }
    let config_resp = config_req.send().await.context("GET /v1/config")?;
    if !config_resp.status().is_success() {
        return Ok(CredInspect {
            ok: false,
            error: Some(format!("GET /v1/config status {}", config_resp.status())),
            config_keys: Vec::new(),
            config_s3_creds: Vec::new(),
            storage_credential_prefixes: 0,
            storage_s3_creds: Vec::new(),
        });
    }
    let catalog_config: Value = config_resp.json().await.context("parse /v1/config")?;
    let prefix = rest_prefix(&catalog_config);

    let mut path = format!("{}/v1/", config.uri);
    if let Some(prefix) = prefix.as_deref() {
        path.push_str(prefix);
        if !path.ends_with('/') {
            path.push('/');
        }
    }
    path.push_str("namespaces/");
    path.push_str(&encode_path_segment(&ident.namespace().to_url_string()));
    path.push_str("/tables/");
    path.push_str(&encode_path_segment(ident.name()));

    let mut table_req = client.get(&path);
    if let Some(token) = bearer_token(config, secrets)? {
        table_req = table_req.bearer_auth(token.expose());
    }
    let table_resp = table_req.send().await.context("GET load-table")?;
    if !table_resp.status().is_success() {
        return Ok(CredInspect {
            ok: false,
            error: Some(format!("GET load-table status {}", table_resp.status())),
            config_keys: Vec::new(),
            config_s3_creds: Vec::new(),
            storage_credential_prefixes: 0,
            storage_s3_creds: Vec::new(),
        });
    }
    let body: Value = table_resp.json().await.context("parse load-table")?;
    Ok(cred_inspect_from_load_body(&body))
}

fn cred_inspect_from_load_body(body: &Value) -> CredInspect {
    let config_obj = body.get("config").and_then(Value::as_object);
    let mut config_keys: Vec<String> = config_obj
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default();
    config_keys.sort();
    let config_s3_creds = s3_cred_names(config_obj);

    let creds = body
        .get("storage-credentials")
        .or_else(|| body.get("storage_credentials"))
        .and_then(Value::as_array);
    let storage_credential_prefixes = creds.map(Vec::len).unwrap_or(0);
    let mut storage_s3_creds = Vec::new();
    if let Some(creds) = creds {
        for cred in creds {
            let names = s3_cred_names(cred.get("config").and_then(Value::as_object));
            for name in names {
                if !storage_s3_creds.contains(&name) {
                    storage_s3_creds.push(name);
                }
            }
        }
    }
    storage_s3_creds.sort();
    CredInspect {
        ok: true,
        error: None,
        config_keys,
        config_s3_creds,
        storage_credential_prefixes,
        storage_s3_creds,
    }
}

fn s3_cred_names(map: Option<&serde_json::Map<String, Value>>) -> Vec<String> {
    let Some(map) = map else {
        return Vec::new();
    };
    let mut names: Vec<String> = map
        .keys()
        .filter(|key| S3_CRED_KEYS.contains(&key.as_str()))
        .cloned()
        .collect();
    names.sort();
    names
}

fn rest_prefix(config: &Value) -> Option<String> {
    config
        .get("overrides")
        .and_then(|v| v.get("prefix"))
        .and_then(Value::as_str)
        .or_else(|| {
            config
                .get("defaults")
                .and_then(|v| v.get("prefix"))
                .and_then(Value::as_str)
        })
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn env_nonempty(key: &str) -> Option<String> {
    match std::env::var(key) {
        Ok(value) if !value.trim().is_empty() => Some(value),
        _ => None,
    }
}

fn seeded_namespace() -> Result<NamespaceIdent> {
    let raw = env_nonempty(NAMESPACE_ENV).unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned());
    let levels: Vec<&str> = raw.split('.').collect();
    parse_namespace(&levels).map_err(|err| anyhow!("{err}"))
}

fn config_from_env(uri: &str) -> Result<IcebergConfig> {
    let warehouse = env_nonempty(WAREHOUSE_ENV).unwrap_or_else(|| DEFAULT_WAREHOUSE.to_owned());
    let catalog_name =
        env_nonempty(CATALOG_NAME_ENV).unwrap_or_else(|| DEFAULT_CATALOG_NAME.to_owned());
    let auth = match env_nonempty(TOKEN_ENV) {
        Some(token) => IcebergAuth::Bearer(SecretRef::Literal(Secret::new(token))),
        None => IcebergAuth::Anonymous,
    };
    let credentials = match (
        env_nonempty(S3_ACCESS_KEY_ENV),
        env_nonempty(S3_SECRET_KEY_ENV),
    ) {
        (Some(access_key_id), Some(secret_access_key)) => Some(S3Keys {
            access_key_id: SecretRef::Literal(Secret::new(access_key_id)),
            secret_access_key: SecretRef::Literal(Secret::new(secret_access_key)),
        }),
        _ => None,
    };
    IcebergConfig::new(
        uri,
        warehouse,
        CatalogName::new(catalog_name),
        auth,
        S3Storage {
            region: env_nonempty(S3_REGION_ENV),
            endpoint: env_nonempty(S3_ENDPOINT_ENV),
            path_style: env_nonempty(S3_ENDPOINT_ENV).is_some(),
            credentials,
        },
    )
    .map_err(|err| anyhow!("{err}"))
}

async fn populated_table(catalog: &IcebergCatalog, ns: &NamespaceIdent) -> Result<TableIdent> {
    if let Some(raw) = env_nonempty(TABLE_ENV) {
        if raw.contains('.') {
            return parse_table_ref(&raw).map_err(|err| anyhow!("{err}"));
        }
        return Ok(TableIdent::new(ns.clone(), raw));
    }
    let tables = catalog
        .list_tables(ns)
        .await
        .map_err(|err| anyhow!("{err}"))?;
    tables
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("namespace {ns} has no tables; set STAIR_ICEBERG_TABLE"))
}

fn ambient_s3_env_names() -> Vec<&'static str> {
    const NAMES: &[&str] = &[
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_PROFILE",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    ];
    NAMES
        .iter()
        .copied()
        .filter(|name| env_nonempty(name).is_some())
        .collect()
}

fn resolve_secret(secrets: &SecretSource, r: &SecretRef) -> Result<Secret<String>> {
    match r {
        SecretRef::Named(name) => secrets.resolve(name).map_err(|err| anyhow!("{err}")),
        SecretRef::Literal(value) => Ok(value.clone()),
    }
}

fn resolve_auth_secret(
    config: &IcebergConfig,
    secrets: &SecretSource,
) -> Result<Option<Secret<String>>> {
    match &config.auth {
        IcebergAuth::Anonymous => Ok(None),
        IcebergAuth::Bearer(r) => Ok(Some(resolve_secret(secrets, r)?)),
        IcebergAuth::OAuth2 { credential, .. } => Ok(Some(resolve_secret(secrets, credential)?)),
        _ => Ok(None),
    }
}

fn encode_path_segment(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(char::from(b));
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn bearer_token(config: &IcebergConfig, secrets: &SecretSource) -> Result<Option<Secret<String>>> {
    match &config.auth {
        IcebergAuth::Bearer(r) => Ok(Some(resolve_secret(secrets, r)?)),
        _ => Ok(None),
    }
}
