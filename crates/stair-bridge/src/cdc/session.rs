// SPDX-License-Identifier: Apache-2.0
//! Replication session: slot commands on one connection, then the `pgoutput` stream.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use postgres_protocol::message::frontend;
use tokio::io::{AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use super::conn::{BoxedIo, Conn, read_message, transient};
use super::pgoutput::{self, Message};
use super::{CdcError, identifier};
use crate::secret::Secret;

/// Standby status updates keep the walsender alive while the relay is not reading, such as during
/// a table copy. `wal_sender_timeout` defaults to 60 s.
const LIVENESS_INTERVAL: Duration = Duration::from_secs(10);
const MIN_VERSION: u32 = 14;
/// Server versions from which `CREATE_REPLICATION_SLOT` takes the option list.
const OPTION_LIST_VERSION: u32 = 15;
/// Seconds from the Unix epoch to 2000-01-01, the server's timestamp epoch.
const PG_EPOCH_UNIX_SECS: u64 = 946_684_800;

/// A direct (not pooled) Postgres endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectEndpoint {
    /// Hostname or IP.
    pub host: String,
    /// Port.
    pub port: u16,
    /// TLS policy; `Required` or `Disabled`.
    pub ssl_mode: crate::SslMode,
}

/// `IDENTIFY_SYSTEM`: which cluster and timeline the slot lives on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SystemId {
    /// The cluster's system identifier.
    pub system_id: u64,
    /// The current timeline.
    pub timeline: u32,
}

/// What `CREATE_REPLICATION_SLOT` returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedSlot {
    /// The slot's consistent point.
    pub consistent_lsn: u64,
    /// The exported snapshot, for a temporary slot. Valid until this session runs another command.
    pub snapshot: Option<String>,
}

/// `X/Y` text of an LSN.
pub(super) fn lsn_text(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// An LSN from its `X/Y` text.
pub(super) fn parse_lsn(text: &str) -> Option<u64> {
    let (high, low) = text.split_once('/')?;
    Some(
        u64::from(u32::from_str_radix(high, 16).ok()?) << 32
            | u64::from(u32::from_str_radix(low, 16).ok()?),
    )
}

fn text_cell(row: &[Option<Bytes>], index: usize) -> Result<&str, CdcError> {
    row.get(index)
        .and_then(Option::as_ref)
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .ok_or(CdcError::Permanent("protocol: reply"))
}

/// The `publication_names` option value: each name checked on its own, then joined by commas.
fn publication_names(names: &[&str]) -> Result<String, CdcError> {
    if names.is_empty() {
        return Err(CdcError::Permanent("config"));
    }
    let checked: Result<Vec<&str>, CdcError> = names.iter().map(|name| identifier(name)).collect();
    Ok(checked?.join(","))
}

/// A connection in replication mode, before `start`.
pub struct ReplicationSession {
    conn: Conn,
}

impl ReplicationSession {
    /// Open a replication-mode connection to `database` as `role`.
    ///
    /// # Errors
    ///
    /// `Transient` on a socket failure; `Permanent` on a refused login or an unsupported TLS mode.
    pub async fn connect(
        endpoint: &DirectEndpoint,
        role: &str,
        password: &Secret<String>,
        database: &str,
    ) -> Result<Self, CdcError> {
        Ok(Self {
            conn: Conn::open(endpoint, role, password, database).await?,
        })
    }

    fn major_version(&self) -> u32 {
        self.conn
            .server_version
            .split(|c: char| !c.is_ascii_digit())
            .next()
            .and_then(|major| major.parse().ok())
            .unwrap_or(0)
    }

    /// `IDENTIFY_SYSTEM`.
    ///
    /// # Errors
    ///
    /// As [`Self::connect`], or `Permanent` on an unreadable reply.
    pub async fn identify_system(&mut self) -> Result<SystemId, CdcError> {
        let rows = self.conn.query("IDENTIFY_SYSTEM").await?;
        let row = rows.first().ok_or(CdcError::Permanent("protocol: reply"))?;
        Ok(SystemId {
            system_id: text_cell(row, 0)?
                .parse()
                .map_err(|_| CdcError::Permanent("protocol: reply"))?,
            timeline: text_cell(row, 1)?
                .parse()
                .map_err(|_| CdcError::Permanent("protocol: reply"))?,
        })
    }

    /// Create a logical `pgoutput` slot. A temporary slot exports its snapshot and dies with this
    /// session; a permanent slot exports none. `failover` needs PostgreSQL 17.
    ///
    /// # Errors
    ///
    /// `Permanent` when the slot exists already or the server refuses the option.
    pub async fn create_slot(
        &mut self,
        slot: &str,
        temporary: bool,
        failover: bool,
    ) -> Result<CreatedSlot, CdcError> {
        let temporary_kw = if temporary { " TEMPORARY" } else { "" };
        let tail = if self.major_version() >= OPTION_LIST_VERSION {
            let snapshot = if temporary { "export" } else { "nothing" };
            let failover = if failover { ", FAILOVER true" } else { "" };
            format!("(SNAPSHOT '{snapshot}'{failover})")
        } else if failover {
            return Err(CdcError::Permanent("failover slot below 17"));
        } else if temporary {
            "EXPORT_SNAPSHOT".to_owned()
        } else {
            "NOEXPORT_SNAPSHOT".to_owned()
        };
        let sql = format!(
            "CREATE_REPLICATION_SLOT \"{}\"{temporary_kw} LOGICAL pgoutput {tail}",
            identifier(slot)?
        );
        let rows = self.conn.query(&sql).await?;
        let row = rows.first().ok_or(CdcError::Permanent("protocol: reply"))?;
        Ok(CreatedSlot {
            consistent_lsn: parse_lsn(text_cell(row, 1)?)
                .ok_or(CdcError::Permanent("protocol: reply"))?,
            snapshot: text_cell(row, 2).ok().map(str::to_owned),
        })
    }

    /// `START_REPLICATION` at `from` with protocol version 2 and no streaming of in-progress
    /// transactions.
    ///
    /// # Errors
    ///
    /// `Permanent` below PostgreSQL 14, for an empty or malformed publication list, or when the
    /// slot or a publication is missing; `Transient` when another session holds the slot.
    pub async fn start(
        mut self,
        slot: &str,
        publications: &[&str],
        from: u64,
    ) -> Result<ChangeStream, CdcError> {
        if self.major_version() < MIN_VERSION {
            return Err(CdcError::Permanent("postgres below 14"));
        }
        let sql = format!(
            "START_REPLICATION SLOT \"{}\" LOGICAL {} (proto_version '2', publication_names '{}', messages 'true')",
            identifier(slot)?,
            lsn_text(from),
            publication_names(publications)?,
        );
        let mut buf = BytesMut::new();
        frontend::query(&sql, &mut buf).map_err(|_| CdcError::Permanent("config"))?;
        self.conn.send(&buf).await?;
        loop {
            match read_message(&mut self.conn.io).await? {
                (b'W', _) => break,
                (b'E', payload) => return Err(super::conn::server_error(&payload)),
                _ => {}
            }
        }
        let (reader, writer) = tokio::io::split(self.conn.io);
        let feedback = Arc::new(Feedback {
            writer: Mutex::new(writer),
            acked: AtomicU64::new(0),
        });
        let liveness = tokio::spawn({
            let feedback = Arc::clone(&feedback);
            async move {
                let mut tick = tokio::time::interval(LIVENESS_INTERVAL);
                loop {
                    tick.tick().await;
                    if feedback.send().await.is_err() {
                        return;
                    }
                }
            }
        });
        Ok(ChangeStream {
            reader,
            feedback,
            liveness,
        })
    }
}

/// The write half and the highest acknowledged LSN. Flush position 0 tells the server nothing, so
/// a status update before the first `ack` only proves liveness.
struct Feedback {
    writer: Mutex<WriteHalf<BoxedIo>>,
    acked: AtomicU64,
}

impl Feedback {
    async fn send(&self) -> Result<(), CdcError> {
        let acked = self.acked.load(Ordering::Acquire);
        let micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|since| {
                since
                    .as_micros()
                    .checked_sub(u128::from(PG_EPOCH_UNIX_SECS) * 1_000_000)
            })
            .and_then(|micros| i64::try_from(micros).ok())
            .unwrap_or_default();
        let mut status = BytesMut::new();
        status.put_u8(b'r');
        status.put_u64(acked); // written
        status.put_u64(acked); // flushed
        status.put_u64(acked); // applied
        status.put_i64(micros);
        status.put_u8(0); // no reply wanted
        let mut out = BytesMut::new();
        frontend::CopyData::new(status.freeze())
            .map_err(|_| CdcError::Permanent("protocol: status"))?
            .write(&mut out);
        let mut writer = self.writer.lock().await;
        writer.write_all(&out).await.map_err(transient)?;
        writer.flush().await.map_err(transient)
    }
}

/// The decoded change stream of one slot.
pub struct ChangeStream {
    reader: ReadHalf<BoxedIo>,
    feedback: Arc<Feedback>,
    liveness: JoinHandle<()>,
}

impl ChangeStream {
    /// The next message. Answers keepalives; never acknowledges data (CDC-L1).
    ///
    /// # Errors
    ///
    /// `Transient` when the connection ends; `Permanent` on a message it cannot decode.
    pub async fn next(&mut self) -> Result<Message, CdcError> {
        loop {
            let (tag, mut payload) = read_message(&mut self.reader).await?;
            match tag {
                b'd' => {
                    if payload.remaining() < 1 {
                        return Err(CdcError::Permanent("protocol: copy data"));
                    }
                    match payload.get_u8() {
                        b'w' => {
                            if payload.remaining() < 24 {
                                return Err(CdcError::Permanent("protocol: copy data"));
                            }
                            payload.advance(24); // start, end, server clock
                            if let Some(message) = pgoutput::parse(payload)? {
                                return Ok(message);
                            }
                        }
                        b'k' => {
                            if payload.remaining() < 17 {
                                return Err(CdcError::Permanent("protocol: copy data"));
                            }
                            let wal_end = payload.get_u64();
                            payload.advance(8);
                            if payload.get_u8() == 1 {
                                self.feedback.send().await?;
                            }
                            return Ok(Message::Keepalive { wal_end });
                        }
                        _ => return Err(CdcError::Permanent("protocol: copy data")),
                    }
                }
                b'E' => return Err(super::conn::server_error(&payload)),
                b'c' => return Err(CdcError::Transient),
                _ => {}
            }
        }
    }

    /// Tell the server everything up to `flushed` is durable in the progress record, which lets it
    /// release WAL up to there.
    ///
    /// # Errors
    ///
    /// `Transient` when the connection is gone.
    pub async fn ack(&mut self, flushed: u64) -> Result<(), CdcError> {
        self.feedback.acked.fetch_max(flushed, Ordering::AcqRel);
        self.feedback.send().await
    }
}

impl Drop for ChangeStream {
    fn drop(&mut self) {
        self.liveness.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lsn_text_round_trips_and_matches_postgres_form() {
        assert_eq!(lsn_text(0x1_0000_0A00), "1/A00");
        assert_eq!(parse_lsn("1/A00"), Some(0x1_0000_0A00));
        assert_eq!(parse_lsn("0/0"), Some(0));
        assert_eq!(parse_lsn("FFFFFFFF/FFFFFFFF"), Some(u64::MAX));
        assert_eq!(parse_lsn("nope"), None);
        assert_eq!(parse_lsn("1/"), None);
    }

    #[test]
    fn keyless_publication_names_join_after_each_name_is_checked() {
        assert_eq!(publication_names(&["a", "b"]).as_deref(), Ok("a,b"));
        assert_eq!(
            publication_names(&["a,b"]),
            Err(CdcError::Permanent("identifier"))
        );
        assert_eq!(publication_names(&[]), Err(CdcError::Permanent("config")));
    }
}
