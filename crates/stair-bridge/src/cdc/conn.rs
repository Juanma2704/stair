// SPDX-License-Identifier: Apache-2.0
//! Replication-mode connection: startup, authentication and simple queries on `postgres-protocol`.
//!
//! Written in-house because `pgwire-replication` 0.5.0 hardcodes `proto_version '1'`
//! (U-PCDC1). It speaks only what the relay needs: no extended protocol, no pipelining.

use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use postgres_protocol::authentication::md5_hash;
use postgres_protocol::authentication::sasl::{ChannelBinding, ScramSha256};
use postgres_protocol::message::frontend;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};

use super::{CdcError, DirectEndpoint};
use crate::retry::{RetryHint, classify_sqlstate};
use crate::secret::Secret;
use crate::ssl::SslMode;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const APPLICATION: &str = "stair-cdc-relay";
/// A backend message above this is a protocol fault, not data.
const MAX_MESSAGE: usize = 256 * 1024 * 1024;
const SCRAM: &str = "SCRAM-SHA-256";

/// Session settings that fix the text form of every value. The relay's copy session sets the
/// same list, so a copied row and a streamed row of one value render alike (§ 1.2 COPY).
pub(super) const OUTPUT_SETTINGS: [(&str, &str); 5] = [
    ("DateStyle", "ISO,YMD"),
    ("IntervalStyle", "iso_8601"),
    ("extra_float_digits", "1"),
    ("bytea_output", "hex"),
    ("TimeZone", "UTC"),
];

pub(super) trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

pub(super) type BoxedIo = Box<dyn Io>;

pub(super) fn transient(err: impl std::fmt::Display) -> CdcError {
    tracing::debug!(error = %err, "cdc connection error");
    CdcError::Transient
}

/// One `ErrorResponse` mapped to an error. Auth failures and the rest of the permanent classes
/// stop the task; a slot held by another walsender (`55006`) retries.
pub(super) fn server_error(payload: &[u8]) -> CdcError {
    let code = payload
        .split(|byte| *byte == 0)
        .find_map(|field| field.strip_prefix(b"C"))
        .and_then(|code| std::str::from_utf8(code).ok())
        .unwrap_or_default();
    if code.starts_with("28") {
        tracing::warn!(code, message = %server_message(payload), "cdc login refused");
        return CdcError::Permanent("authentication: server refused login");
    }
    if code == "55006" {
        return CdcError::Transient;
    }
    match classify_sqlstate(code) {
        (RetryHint::Retryable, _) => CdcError::Transient,
        (RetryHint::Permanent, reason) => CdcError::Permanent(reason),
    }
}

/// The SCRAM client. It cannot bind to the TLS channel, so it says so (`n,,`). `unrequested()`
/// sends `y,,`, which a server that offers `SCRAM-SHA-256-PLUS` (Neon) refuses as a downgrade.
fn scram_start(password: &Secret<String>) -> ScramSha256 {
    ScramSha256::new(password.expose().as_bytes(), ChannelBinding::unsupported())
}

/// The `M` field of an `ErrorResponse`: the server's text, never the client's password.
fn server_message(payload: &[u8]) -> String {
    payload
        .split(|byte| *byte == 0)
        .find_map(|field| field.strip_prefix(b"M"))
        .map(|text| String::from_utf8_lossy(text).into_owned())
        .unwrap_or_default()
}

pub(super) async fn read_message<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<(u8, Bytes), CdcError> {
    let tag = reader.read_u8().await.map_err(transient)?;
    let len = reader.read_i32().await.map_err(transient)?;
    let len = usize::try_from(len)
        .ok()
        .and_then(|len| len.checked_sub(4))
        .filter(|len| *len <= MAX_MESSAGE)
        .ok_or(CdcError::Permanent("protocol: message length"))?;
    let mut payload = vec![0; len];
    reader.read_exact(&mut payload).await.map_err(transient)?;
    Ok((tag, payload.into()))
}

fn cstr(buf: &mut Bytes) -> Result<String, CdcError> {
    let end = buf
        .iter()
        .position(|byte| *byte == 0)
        .ok_or(CdcError::Permanent("protocol: string"))?;
    let text = String::from_utf8(buf.split_to(end).to_vec())
        .map_err(|_| CdcError::Permanent("protocol: utf8"))?;
    buf.advance(1);
    Ok(text)
}

/// The authenticated connection, before or without a replication stream.
pub(super) struct Conn {
    pub(super) io: BoxedIo,
    pub(super) server_version: String,
}

impl Conn {
    pub(super) async fn open(
        endpoint: &DirectEndpoint,
        role: &str,
        password: &Secret<String>,
        database: &str,
    ) -> Result<Self, CdcError> {
        let tcp = tokio::time::timeout(
            CONNECT_TIMEOUT,
            TcpStream::connect((endpoint.host.as_str(), endpoint.port)),
        )
        .await
        .map_err(transient)?
        .map_err(transient)?;
        tcp.set_nodelay(true).map_err(transient)?;
        let io = match endpoint.ssl_mode {
            SslMode::Disabled => Box::new(tcp) as BoxedIo,
            SslMode::Required => upgrade(tcp, &endpoint.host).await?,
            SslMode::Preferred | SslMode::VerifyCa | SslMode::VerifyFull => {
                return Err(CdcError::Permanent("config"));
            }
        };
        let mut conn = Self {
            io,
            server_version: String::new(),
        };
        conn.startup(role, password, database).await?;
        Ok(conn)
    }

    pub(super) async fn send(&mut self, buf: &BytesMut) -> Result<(), CdcError> {
        self.io.write_all(buf).await.map_err(transient)?;
        self.io.flush().await.map_err(transient)
    }

    async fn startup(
        &mut self,
        role: &str,
        password: &Secret<String>,
        database: &str,
    ) -> Result<(), CdcError> {
        let options = OUTPUT_SETTINGS
            .iter()
            .map(|(name, value)| format!("-c {name}={value}"))
            .collect::<Vec<_>>()
            .join(" ");
        let mut buf = BytesMut::new();
        frontend::startup_message(
            [
                ("user", role),
                ("database", database),
                ("replication", "database"),
                ("application_name", APPLICATION),
                ("options", options.as_str()),
            ],
            &mut buf,
        )
        .map_err(|_| CdcError::Permanent("config"))?;
        self.send(&buf).await?;
        let mut scram = None;
        loop {
            let (tag, mut payload) = read_message(&mut self.io).await?;
            match tag {
                b'R' => {
                    self.authenticate(&mut payload, role, password, &mut scram)
                        .await?
                }
                b'S' => {
                    if cstr(&mut payload)? == "server_version" {
                        self.server_version = cstr(&mut payload)?;
                    }
                }
                b'E' => return Err(server_error(&payload)),
                b'Z' => return Ok(()),
                _ => {}
            }
        }
    }

    async fn authenticate(
        &mut self,
        payload: &mut Bytes,
        role: &str,
        password: &Secret<String>,
        scram: &mut Option<ScramSha256>,
    ) -> Result<(), CdcError> {
        let refused = |reason| CdcError::Permanent(reason);
        if payload.remaining() < 4 {
            return Err(CdcError::Permanent("protocol: authentication"));
        }
        let mut out = BytesMut::new();
        let written = match payload.get_i32() {
            0 => return Ok(()),
            3 => frontend::password_message(password.expose().as_bytes(), &mut out),
            5 if payload.remaining() >= 4 => {
                let salt = [payload[0], payload[1], payload[2], payload[3]];
                let hash = md5_hash(role.as_bytes(), password.expose().as_bytes(), salt);
                frontend::password_message(hash.as_bytes(), &mut out)
            }
            10 => {
                let offered: Vec<String> =
                    std::iter::from_fn(|| cstr(payload).ok().filter(|m| !m.is_empty())).collect();
                if !offered.iter().any(|mechanism| mechanism == SCRAM) {
                    tracing::warn!(?offered, "cdc server offers no SCRAM-SHA-256");
                    return Err(refused("authentication: no SCRAM-SHA-256"));
                }
                let client = scram.insert(scram_start(password));
                frontend::sasl_initial_response(SCRAM, client.message(), &mut out)
            }
            11 => {
                let client = scram
                    .as_mut()
                    .ok_or(refused("authentication: scram continue before start"))?;
                client.update(&payload[..]).map_err(|err| {
                    tracing::warn!(error = %err, "cdc scram client update failed");
                    refused("authentication: scram update")
                })?;
                frontend::sasl_response(client.message(), &mut out)
            }
            12 => {
                return scram
                    .take()
                    .ok_or(refused("authentication: scram final before start"))?
                    .finish(&payload[..])
                    .map_err(|err| {
                        tracing::warn!(error = %err, "cdc scram client finish failed");
                        refused("authentication: scram finish")
                    });
            }
            method => {
                tracing::warn!(method, "cdc unsupported authentication request");
                return Err(refused("authentication: unsupported method"));
            }
        };
        written.map_err(|_| CdcError::Permanent("protocol: authentication"))?;
        self.send(&out).await
    }

    /// One simple query; every row as text cells. A server error leaves the session usable.
    pub(super) async fn query(&mut self, sql: &str) -> Result<Vec<Vec<Option<Bytes>>>, CdcError> {
        let mut buf = BytesMut::new();
        frontend::query(sql, &mut buf).map_err(|_| CdcError::Permanent("config"))?;
        self.send(&buf).await?;
        let mut rows = Vec::new();
        let mut failure = None;
        loop {
            let (tag, mut payload) = read_message(&mut self.io).await?;
            match tag {
                b'D' => rows.push(data_row(&mut payload)?),
                b'E' => failure = Some(server_error(&payload)),
                b'Z' => return failure.map_or(Ok(rows), Err),
                _ => {}
            }
        }
    }
}

fn data_row(payload: &mut Bytes) -> Result<Vec<Option<Bytes>>, CdcError> {
    let bad = CdcError::Permanent("protocol: data row");
    if payload.remaining() < 2 {
        return Err(bad);
    }
    let count = payload.get_i16();
    let mut row = Vec::new();
    for _ in 0..count {
        if payload.remaining() < 4 {
            return Err(bad);
        }
        row.push(match usize::try_from(payload.get_i32()) {
            Err(_) => None,
            Ok(len) if len <= payload.remaining() => Some(payload.split_to(len)),
            Ok(_) => return Err(bad),
        });
    }
    Ok(row)
}

async fn upgrade(mut tcp: TcpStream, host: &str) -> Result<BoxedIo, CdcError> {
    let mut request = BytesMut::new();
    frontend::ssl_request(&mut request);
    tcp.write_all(&request).await.map_err(transient)?;
    if tcp.read_u8().await.map_err(transient)? != b'S' {
        return Err(CdcError::Permanent("tls refused"));
    }
    let connector = crate::tls::connector().map_err(|_| CdcError::Permanent("config"))?;
    let mut make = postgres_native_tls::MakeTlsConnector::new(connector);
    let tls = MakeTlsConnect::<TcpStream>::make_tls_connect(&mut make, host)
        .map_err(|_| CdcError::Permanent("config"))?;
    Ok(Box::new(tls.connect(tcp).await.map_err(transient)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scram_client_declares_no_channel_binding() {
        let client = scram_start(&Secret::new("pw".to_owned()));

        assert!(client.message().starts_with(b"n,,"));
    }
}
