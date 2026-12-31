// SPDX-License-Identifier: Apache-2.0
//! `pgoutput` messages, text format, protocol version 2 without streaming.
//!
//! Timestamps stay in the server's epoch (microseconds since 2000-01-01); the relay converts
//! them (`pg_to_unix_us`).

use bytes::{Buf, Bytes};

use super::CdcError;

const BAD: CdcError = CdcError::Permanent("protocol: pgoutput");
const KEY_FLAG: u8 = 1;

/// One decoded replication message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// Start of a transaction.
    Begin {
        /// The transaction's commit LSN.
        final_lsn: u64,
        /// Commit time, microseconds since 2000-01-01.
        commit_us: i64,
        /// Transaction id.
        xid: u32,
    },
    /// Column layout of a relation, sent before its first change in a session.
    Relation(RelationMsg),
    /// A new row.
    Insert {
        /// Relation oid.
        rel: u32,
        /// The row.
        new: Tuple,
    },
    /// A changed row. `old` is present under `REPLICA IDENTITY FULL` or on a key change.
    Update {
        /// Relation oid.
        rel: u32,
        /// The old row, or its key columns.
        old: Option<Tuple>,
        /// The new row; a TOASTed value that did not change is [`Datum::Unchanged`].
        new: Tuple,
    },
    /// A removed row.
    Delete {
        /// Relation oid.
        rel: u32,
        /// The old row, or its key columns.
        old: Tuple,
    },
    /// `TRUNCATE` of published relations.
    Truncate {
        /// Relation oids.
        rels: Vec<u32>,
    },
    /// End of a transaction.
    Commit {
        /// Commit LSN.
        commit_lsn: u64,
        /// LSN after the commit record.
        end_lsn: u64,
        /// Commit time, microseconds since 2000-01-01.
        commit_us: i64,
    },
    /// Server heartbeat; carries the server's WAL end.
    Keepalive {
        /// Server WAL end.
        wal_end: u64,
    },
}

/// One column value in text format.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Datum {
    /// SQL NULL.
    Null,
    /// A TOASTed value the update did not change; the server did not send it.
    Unchanged,
    /// The type's text output.
    Text(Bytes),
}

/// One row, a datum per column in relation order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tuple(pub Vec<Datum>);

/// A `Relation` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationMsg {
    /// Relation oid.
    pub oid: u32,
    /// Schema name.
    pub schema: String,
    /// Relation name.
    pub name: String,
    /// `d`, `n`, `f` or `i`.
    pub replica_identity: u8,
    /// Columns in table order.
    pub columns: Vec<RelColumn>,
}

/// One column of a [`RelationMsg`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelColumn {
    /// Column name.
    pub name: String,
    /// Type oid.
    pub type_oid: u32,
    /// The server's replica-identity flag. Under `REPLICA IDENTITY FULL` it is set on every column.
    pub key: bool,
}

fn need(buf: &Bytes, len: usize) -> Result<(), CdcError> {
    if buf.remaining() < len {
        Err(BAD)
    } else {
        Ok(())
    }
}

fn cstr(buf: &mut Bytes) -> Result<String, CdcError> {
    let end = buf.iter().position(|byte| *byte == 0).ok_or(BAD)?;
    let text = String::from_utf8(buf.split_to(end).to_vec()).map_err(|_| BAD)?;
    buf.advance(1);
    Ok(text)
}

fn tuple(buf: &mut Bytes) -> Result<Tuple, CdcError> {
    need(buf, 2)?;
    let columns = buf.get_i16();
    let mut datums = Vec::with_capacity(usize::try_from(columns).map_err(|_| BAD)?);
    for _ in 0..columns {
        need(buf, 1)?;
        datums.push(match buf.get_u8() {
            b'n' => Datum::Null,
            b'u' => Datum::Unchanged,
            b't' => {
                need(buf, 4)?;
                let len = usize::try_from(buf.get_i32()).map_err(|_| BAD)?;
                need(buf, len)?;
                Datum::Text(buf.split_to(len))
            }
            _ => return Err(BAD),
        });
    }
    Ok(Tuple(datums))
}

fn relation(buf: &mut Bytes) -> Result<RelationMsg, CdcError> {
    need(buf, 4)?;
    let oid = buf.get_u32();
    let schema = cstr(buf)?;
    let name = cstr(buf)?;
    need(buf, 3)?;
    let replica_identity = buf.get_u8();
    let count = usize::try_from(buf.get_i16()).map_err(|_| BAD)?;
    let mut columns = Vec::with_capacity(count);
    for _ in 0..count {
        need(buf, 1)?;
        let flags = buf.get_u8();
        let name = cstr(buf)?;
        need(buf, 8)?;
        let type_oid = buf.get_u32();
        buf.advance(4); // type modifier
        columns.push(RelColumn {
            name,
            type_oid,
            key: flags & KEY_FLAG != 0,
        });
    }
    Ok(RelationMsg {
        oid,
        schema,
        name,
        replica_identity,
        columns,
    })
}

/// Decode one `pgoutput` payload. `None` for kinds the relay ignores (`Type`, `Origin`, logical
/// decoding messages).
///
/// # Errors
///
/// `Permanent` on a truncated payload, a binary datum, or a streaming-transaction message (the
/// relay never asks for streaming).
pub(super) fn parse(mut buf: Bytes) -> Result<Option<Message>, CdcError> {
    need(&buf, 1)?;
    let kind = buf.get_u8();
    let buf = &mut buf;
    Ok(Some(match kind {
        b'B' => {
            need(buf, 20)?;
            Message::Begin {
                final_lsn: buf.get_u64(),
                commit_us: buf.get_i64(),
                xid: buf.get_u32(),
            }
        }
        b'C' => {
            need(buf, 25)?;
            buf.advance(1); // flags
            Message::Commit {
                commit_lsn: buf.get_u64(),
                end_lsn: buf.get_u64(),
                commit_us: buf.get_i64(),
            }
        }
        b'R' => Message::Relation(relation(buf)?),
        b'I' => {
            need(buf, 5)?;
            let rel = buf.get_u32();
            if buf.get_u8() != b'N' {
                return Err(BAD);
            }
            Message::Insert {
                rel,
                new: tuple(buf)?,
            }
        }
        b'U' => {
            need(buf, 5)?;
            let rel = buf.get_u32();
            let old = match buf.get_u8() {
                b'K' | b'O' => {
                    let old = tuple(buf)?;
                    need(buf, 1)?;
                    if buf.get_u8() != b'N' {
                        return Err(BAD);
                    }
                    Some(old)
                }
                b'N' => None,
                _ => return Err(BAD),
            };
            Message::Update {
                rel,
                old,
                new: tuple(buf)?,
            }
        }
        b'D' => {
            need(buf, 5)?;
            let rel = buf.get_u32();
            if !matches!(buf.get_u8(), b'K' | b'O') {
                return Err(BAD);
            }
            Message::Delete {
                rel,
                old: tuple(buf)?,
            }
        }
        b'T' => {
            need(buf, 5)?;
            let count = usize::try_from(buf.get_i32()).map_err(|_| BAD)?;
            buf.advance(1); // CASCADE and RESTART IDENTITY flags
            need(buf, count.checked_mul(4).ok_or(BAD)?)?;
            Message::Truncate {
                rels: (0..count).map(|_| buf.get_u32()).collect(),
            }
        }
        b'Y' | b'O' | b'M' => return Ok(None),
        _ => return Err(BAD),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BufMut;

    fn put_str(out: &mut Vec<u8>, text: &str) {
        out.extend_from_slice(text.as_bytes());
        out.push(0);
    }

    fn text(value: &str) -> Vec<u8> {
        let mut out = vec![b't'];
        out.put_i32(i32::try_from(value.len()).expect("len"));
        out.extend_from_slice(value.as_bytes());
        out
    }

    fn row(cells: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        out.put_i16(i16::try_from(cells.len()).expect("columns"));
        for cell in cells {
            out.extend_from_slice(cell);
        }
        out
    }

    fn parsed(payload: Vec<u8>) -> Message {
        parse(payload.into()).expect("parse").expect("message")
    }

    #[test]
    fn begin_and_commit_carry_lsns_and_server_epoch_times() {
        let mut begin = vec![b'B'];
        begin.put_u64(0x1_0000_0010);
        begin.put_i64(-5);
        begin.put_u32(7);
        assert_eq!(
            parsed(begin),
            Message::Begin {
                final_lsn: 0x1_0000_0010,
                commit_us: -5,
                xid: 7
            }
        );
        let mut commit = vec![b'C', 0];
        commit.put_u64(10);
        commit.put_u64(20);
        commit.put_i64(30);
        assert_eq!(
            parsed(commit),
            Message::Commit {
                commit_lsn: 10,
                end_lsn: 20,
                commit_us: 30
            }
        );
    }

    #[test]
    fn relation_marks_key_columns_from_the_flag_bit() {
        let mut msg = vec![b'R'];
        msg.put_u32(16385);
        put_str(&mut msg, "public");
        put_str(&mut msg, "t");
        msg.put_u8(b'f');
        msg.put_i16(2);
        for (flags, name, oid) in [(1u8, "id", 23u32), (0, "v", 25)] {
            msg.put_u8(flags);
            put_str(&mut msg, name);
            msg.put_u32(oid);
            msg.put_i32(-1);
        }
        let Message::Relation(rel) = parsed(msg) else {
            panic!("not a relation");
        };
        assert_eq!(
            (rel.oid, rel.schema.as_str(), rel.name.as_str()),
            (16385, "public", "t")
        );
        assert_eq!(rel.replica_identity, b'f');
        assert_eq!(
            rel.columns
                .iter()
                .map(|c| (c.name.as_str(), c.type_oid, c.key))
                .collect::<Vec<_>>(),
            [("id", 23, true), ("v", 25, false)]
        );
    }

    #[test]
    fn update_reads_old_tuple_then_new_with_unchanged() {
        let mut msg = vec![b'U'];
        msg.put_u32(1);
        msg.push(b'O');
        msg.extend(row(&[&text("1"), &text("old")]));
        msg.push(b'N');
        msg.extend(row(&[&text("1"), b"u"]));
        let Message::Update { rel, old, new } = parsed(msg) else {
            panic!("not an update");
        };
        assert_eq!(rel, 1);
        assert_eq!(
            old,
            Some(Tuple(vec![
                Datum::Text("1".into()),
                Datum::Text("old".into())
            ]))
        );
        assert_eq!(new, Tuple(vec![Datum::Text("1".into()), Datum::Unchanged]));
    }

    #[test]
    fn insert_delete_and_truncate_decode() {
        let mut insert = vec![b'I'];
        insert.put_u32(2);
        insert.push(b'N');
        insert.extend(row(&[b"n", &text("x")]));
        assert_eq!(
            parsed(insert),
            Message::Insert {
                rel: 2,
                new: Tuple(vec![Datum::Null, Datum::Text("x".into())])
            }
        );
        let mut delete = vec![b'D'];
        delete.put_u32(2);
        delete.push(b'K');
        delete.extend(row(&[&text("9")]));
        assert_eq!(
            parsed(delete),
            Message::Delete {
                rel: 2,
                old: Tuple(vec![Datum::Text("9".into())])
            }
        );
        let mut truncate = vec![b'T'];
        truncate.put_i32(2);
        truncate.push(0);
        truncate.put_u32(5);
        truncate.put_u32(6);
        assert_eq!(parsed(truncate), Message::Truncate { rels: vec![5, 6] });
    }

    #[test]
    fn ignored_kinds_are_none_and_bad_payloads_are_permanent() {
        assert_eq!(parse(Bytes::from_static(b"Y")), Ok(None));
        assert_eq!(parse(Bytes::from_static(b"M")), Ok(None));
        assert_eq!(parse(Bytes::from_static(b"S")), Err(BAD));
        assert_eq!(parse(Bytes::from_static(b"B\0")), Err(BAD));
        let mut binary = vec![b'I'];
        binary.put_u32(1);
        binary.push(b'N');
        binary.extend(row(&[b"b"]));
        assert_eq!(parse(binary.into()), Err(BAD));
    }
}
