// SPDX-License-Identifier: Apache-2.0
//! The scrape endpoint (architecture D6): its own listener, `GET /metrics` and nothing else,
//! loopback by default, and a bearer token before it may listen on any other address.

use std::net::SocketAddr;

use axum::Router;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

/// `host:port` the scrape endpoint listens on, or `off`. Unset: the process's loopback default.
pub const LISTEN_ENV: &str = "STAIR_METRICS_LISTEN";
/// Name of the secret that holds the scrape bearer token (resolved like every other secret).
pub const TOKEN_NAME_ENV: &str = "STAIR_METRICS_TOKEN_NAME";

/// The shortest token accepted, as for the admin token.
const MIN_TOKEN_BYTES: usize = 32;

/// The Prometheus text format.
const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ExporterError {
    /// `STAIR_METRICS_LISTEN` is neither `off` nor an address.
    #[error("{LISTEN_ENV} must be off or host:port")]
    InvalidListen,
    /// A non-loopback listen address with no token secret named.
    #[error("{LISTEN_ENV} is not loopback, so {TOKEN_NAME_ENV} must name a token secret")]
    NonLoopbackNeedsToken,
    /// The named token secret did not resolve.
    #[error("the metrics token secret named by {TOKEN_NAME_ENV} is not set")]
    TokenMissing,
    /// The token is under 32 bytes.
    #[error("the metrics token must be at least {MIN_TOKEN_BYTES} bytes")]
    TokenTooShort,
}

/// The scrape token, kept as its SHA-256 digest and compared in constant time, so neither its
/// value nor its length shows in timing.
#[derive(Clone)]
pub struct TokenDigest([u8; 32]);

impl std::fmt::Debug for TokenDigest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TokenDigest(..)")
    }
}

impl TokenDigest {
    /// The digest of `token`, refused under 32 bytes.
    pub fn of(token: &[u8]) -> Result<Self, ExporterError> {
        if token.len() < MIN_TOKEN_BYTES {
            return Err(ExporterError::TokenTooShort);
        }
        Ok(TokenDigest(Sha256::digest(token).into()))
    }

    fn matches(&self, presented: &[u8]) -> bool {
        let presented: [u8; 32] = Sha256::digest(presented).into();
        presented
            .iter()
            .zip(self.0.iter())
            .fold(0u8, |diff, (a, b)| diff | (a ^ b))
            == 0
    }
}

/// Where the endpoint listens and what it asks of a scraper.
#[derive(Clone, Debug)]
pub struct ExporterConfig {
    /// `None` is off.
    pub listen: Option<SocketAddr>,
    /// `None` serves any caller that reaches the address (loopback only).
    pub token: Option<TokenDigest>,
}

impl ExporterConfig {
    /// Reads `STAIR_METRICS_LISTEN` and `STAIR_METRICS_TOKEN_NAME`; `resolve` turns a secret
    /// name into its bytes (the process's `SecretSource`).
    pub fn from_env(
        default_listen: SocketAddr,
        resolve: impl FnOnce(&str) -> Option<Vec<u8>>,
    ) -> Result<Self, ExporterError> {
        let listen = std::env::var(LISTEN_ENV).ok();
        let token_name = std::env::var(TOKEN_NAME_ENV).ok();
        Self::parse(
            listen.as_deref(),
            token_name.as_deref(),
            default_listen,
            resolve,
        )
    }

    /// The rules of [`Self::from_env`] over given values. A blank value counts as unset.
    pub fn parse(
        listen: Option<&str>,
        token_name: Option<&str>,
        default_listen: SocketAddr,
        resolve: impl FnOnce(&str) -> Option<Vec<u8>>,
    ) -> Result<Self, ExporterError> {
        let listen = match listen.map(str::trim).filter(|raw| !raw.is_empty()) {
            None => Some(default_listen),
            Some("off") => None,
            Some(raw) => Some(
                raw.parse::<SocketAddr>()
                    .map_err(|_| ExporterError::InvalidListen)?,
            ),
        };
        let token = match token_name.map(str::trim).filter(|raw| !raw.is_empty()) {
            None => None,
            Some(name) => {
                let token = resolve(name).ok_or(ExporterError::TokenMissing)?;
                Some(TokenDigest::of(&token)?)
            }
        };
        if let Some(addr) = listen
            && !addr.ip().is_loopback()
            && token.is_none()
        {
            return Err(ExporterError::NonLoopbackNeedsToken);
        }
        Ok(ExporterConfig { listen, token })
    }
}

/// A bound scrape endpoint, not yet serving.
pub struct Exporter {
    listener: TcpListener,
    token: Option<TokenDigest>,
}

impl Exporter {
    /// Binds the configured address. `Ok(None)` when the endpoint is off.
    pub async fn bind(config: ExporterConfig) -> std::io::Result<Option<Exporter>> {
        let Some(addr) = config.listen else {
            return Ok(None);
        };
        let listener = TcpListener::bind(addr).await?;
        Ok(Some(Exporter {
            listener,
            token: config.token,
        }))
    }

    /// The bound address (a `:0` port resolved).
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serves until `shutdown`, on a task of its own. A serve error is logged, never fatal: the
    /// process keeps doing its work without its metrics.
    pub fn spawn(self, shutdown: CancellationToken) -> tokio::task::JoinHandle<()> {
        let addr = self.listener.local_addr().ok();
        tracing::info!(?addr, token = self.token.is_some(), "metrics endpoint");
        tokio::spawn(async move {
            if let Err(error) = serve(self.listener, self.token, shutdown).await {
                tracing::warn!(%error, "metrics endpoint stopped");
            }
        })
    }
}

/// Serves `GET /metrics` on `listener` until `shutdown`.
pub async fn serve(
    listener: TcpListener,
    token: Option<TokenDigest>,
    shutdown: CancellationToken,
) -> std::io::Result<()> {
    let app = Router::new().route(
        "/metrics",
        get(move |headers: HeaderMap| async move { scrape(token.as_ref(), &headers) }),
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await
}

fn scrape(token: Option<&TokenDigest>, headers: &HeaderMap) -> Response {
    if let Some(token) = token {
        let presented = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.as_bytes().strip_prefix(b"Bearer "));
        if !presented.is_some_and(|presented| token.matches(presented)) {
            return (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, "Bearer")],
            )
                .into_response();
        }
    }
    ([(header::CONTENT_TYPE, CONTENT_TYPE)], crate::encode()).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOOPBACK: &str = "127.0.0.1:9461";
    const TOKEN: &[u8] = b"0123456789abcdef0123456789abcdef";

    fn default_listen() -> SocketAddr {
        LOOPBACK.parse().unwrap()
    }

    fn parse(listen: Option<&str>, name: Option<&str>) -> Result<ExporterConfig, ExporterError> {
        ExporterConfig::parse(listen, name, default_listen(), |name| {
            (name == "metrics-token").then(|| TOKEN.to_vec())
        })
    }

    #[test]
    fn metrics_exporter_defaults_to_loopback_without_token() {
        let config = parse(None, None).unwrap();
        assert_eq!(config.listen, Some(default_listen()));
        assert!(config.token.is_none());
        assert_eq!(
            parse(Some("  "), None).unwrap().listen,
            Some(default_listen())
        );
    }

    #[test]
    fn metrics_exporter_off_binds_nothing() {
        assert_eq!(parse(Some("off"), None).unwrap().listen, None);
    }

    #[test]
    fn metrics_exporter_refuses_non_loopback_without_token() {
        assert_eq!(
            parse(Some("0.0.0.0:9461"), None).unwrap_err(),
            ExporterError::NonLoopbackNeedsToken
        );
        assert_eq!(
            parse(Some("[::]:9461"), None).unwrap_err(),
            ExporterError::NonLoopbackNeedsToken
        );
        let config = parse(Some("0.0.0.0:9461"), Some("metrics-token")).unwrap();
        assert!(config.token.is_some());
    }

    #[test]
    fn metrics_exporter_refuses_bad_values() {
        assert_eq!(
            parse(Some("everywhere"), None).unwrap_err(),
            ExporterError::InvalidListen
        );
        assert_eq!(
            parse(None, Some("missing")).unwrap_err(),
            ExporterError::TokenMissing
        );
        let short = ExporterConfig::parse(None, Some("t"), default_listen(), |_| {
            Some(b"short".to_vec())
        });
        assert_eq!(short.unwrap_err(), ExporterError::TokenTooShort);
    }

    #[test]
    fn metrics_exporter_token_debug_hides_value() {
        let digest = TokenDigest::of(TOKEN).unwrap();
        assert_eq!(format!("{digest:?}"), "TokenDigest(..)");
        assert!(digest.matches(TOKEN));
        assert!(!digest.matches(b"0123456789abcdef0123456789abcdeF"));
    }

    async fn served(token: Option<TokenDigest>) -> (SocketAddr, CancellationToken) {
        let config = ExporterConfig {
            listen: Some("127.0.0.1:0".parse().unwrap()),
            token,
        };
        let exporter = Exporter::bind(config).await.unwrap().unwrap();
        let addr = exporter.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        drop(exporter.spawn(shutdown.clone()));
        (addr, shutdown)
    }

    #[tokio::test]
    async fn metrics_exporter_serves_text_format_on_metrics_only() {
        let (addr, shutdown) = served(None).await;
        let client = reqwest::Client::new();
        let page = client
            .get(format!("http://{addr}/metrics"))
            .send()
            .await
            .unwrap();
        assert_eq!(page.status(), 200);
        assert!(
            page.headers()[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/plain; version=0.0.4")
        );
        let other = client
            .get(format!("http://{addr}/healthz"))
            .send()
            .await
            .unwrap();
        assert_eq!(other.status(), 404);
        shutdown.cancel();
    }

    #[tokio::test]
    async fn metrics_exporter_token_gates_the_page() {
        let (addr, shutdown) = served(Some(TokenDigest::of(TOKEN).unwrap())).await;
        let client = reqwest::Client::new();
        let url = format!("http://{addr}/metrics");
        let none = client.get(&url).send().await.unwrap();
        assert_eq!(none.status(), 401);
        let wrong = client
            .get(&url)
            .bearer_auth("0123456789abcdef0123456789abcdeX")
            .send()
            .await
            .unwrap();
        assert_eq!(wrong.status(), 401);
        let right = client
            .get(&url)
            .bearer_auth(std::str::from_utf8(TOKEN).unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(right.status(), 200);
        shutdown.cancel();
    }
}
