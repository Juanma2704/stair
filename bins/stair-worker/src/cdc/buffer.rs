// SPDX-License-Identifier: Apache-2.0
//! The transaction buffer (D-CDC13): records wait here until `Commit`. Past the memory bound
//! the rest goes to a spill file, which is only a cache: a crash replays the transaction from
//! the slot.

use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use stair_codec::TableId;
use stair_log::LogRecord;

pub(crate) struct TxBuffer {
    limit: u64,
    dir: PathBuf,
    bytes: u64,
    resident: u64,
    memory: BTreeMap<[u8; 16], Vec<LogRecord>>,
    /// Per table, the file offsets of its spilled records, in push order.
    spilled: BTreeMap<[u8; 16], Vec<u64>>,
    spill: Option<Spill>,
}

struct Spill {
    file: File,
    path: PathBuf,
    len: u64,
}

impl Drop for Spill {
    fn drop(&mut self) {
        // The file is a cache; a leftover is harmless and the next start does not read it.
        let _ = std::fs::remove_file(&self.path);
    }
}

fn frame(rec: &LogRecord) -> Vec<u8> {
    // A CDC record always has a value (U-1 D-U1-6); an empty one is never written.
    let value = rec.value.as_deref().unwrap_or_default();
    let mut out = Vec::with_capacity(8 + rec.key.len() + value.len());
    out.extend_from_slice(
        &u32::try_from(rec.key.len())
            .unwrap_or(u32::MAX)
            .to_be_bytes(),
    );
    out.extend_from_slice(&u32::try_from(value.len()).unwrap_or(u32::MAX).to_be_bytes());
    out.extend_from_slice(&rec.key);
    out.extend_from_slice(value);
    out
}

fn read_record(file: &File, offset: u64) -> io::Result<LogRecord> {
    let mut head = [0u8; 8];
    file.read_exact_at(&mut head, offset)?;
    let key_len = u32::from_be_bytes([head[0], head[1], head[2], head[3]]) as usize;
    let value_len = u32::from_be_bytes([head[4], head[5], head[6], head[7]]) as usize;
    let mut body = vec![0u8; key_len + value_len];
    file.read_exact_at(&mut body, offset + 8)?;
    let value = Bytes::from(body.split_off(key_len));
    Ok(LogRecord {
        key: Bytes::from(body),
        value: Some(value),
    })
}

fn size_of(rec: &LogRecord) -> u64 {
    (rec.key.len() + rec.value.as_ref().map_or(0, Bytes::len)) as u64
}

impl TxBuffer {
    pub(crate) fn new(limit: u64, dir: &Path) -> Self {
        Self {
            limit,
            dir: dir.to_owned(),
            bytes: 0,
            resident: 0,
            memory: BTreeMap::new(),
            spilled: BTreeMap::new(),
            spill: None,
        }
    }

    pub(crate) fn push(&mut self, table: TableId, rec: LogRecord) -> io::Result<()> {
        let size = size_of(&rec);
        self.bytes += size;
        if self.resident + size <= self.limit && self.spill.is_none() {
            self.resident += size;
            self.memory.entry(table.0).or_default().push(rec);
            return Ok(());
        }
        let spill = match &mut self.spill {
            Some(spill) => spill,
            None => {
                let path = self
                    .dir
                    .join(format!("stair-cdc-{:032x}", rand::random::<u128>()));
                let file = File::options()
                    .create_new(true)
                    .read(true)
                    .write(true)
                    .open(&path)?;
                self.spill.insert(Spill { file, path, len: 0 })
            }
        };
        let framed = frame(&rec);
        spill.file.write_all_at(&framed, spill.len)?;
        self.spilled.entry(table.0).or_default().push(spill.len);
        spill.len += framed.len() as u64;
        Ok(())
    }

    /// Encoded bytes pushed since the transaction began, resident or spilled.
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Every table's records in push order, which is ordinal order. Empties the buffer.
    pub(crate) fn drain(&mut self) -> io::Result<Vec<(TableId, Vec<LogRecord>)>> {
        let mut spilled = std::mem::take(&mut self.spilled);
        let mut out = Vec::new();
        for (id, mut records) in std::mem::take(&mut self.memory) {
            for offset in spilled.remove(&id).unwrap_or_default() {
                records.push(self.read(offset)?);
            }
            out.push((TableId(id), records));
        }
        for (id, offsets) in spilled {
            let records = offsets
                .into_iter()
                .map(|offset| self.read(offset))
                .collect::<io::Result<_>>()?;
            out.push((TableId(id), records));
        }
        self.bytes = 0;
        self.resident = 0;
        self.spill = None;
        Ok(out)
    }

    fn read(&self, offset: u64) -> io::Result<LogRecord> {
        let spill = self
            .spill
            .as_ref()
            .ok_or_else(|| io::Error::other("spill file is gone"))?;
        read_record(&spill.file, offset)
    }

    /// Drops the transaction (a skipped replay or a stop).
    pub(crate) fn discard(&mut self) {
        self.memory.clear();
        self.spilled.clear();
        self.bytes = 0;
        self.resident = 0;
        self.spill = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(n: u8, len: usize) -> LogRecord {
        LogRecord {
            key: Bytes::from(vec![n]),
            value: Some(Bytes::from(vec![n; len])),
        }
    }

    #[test]
    fn spilled_records_drain_in_push_order_per_table() {
        let dir = std::env::temp_dir();
        let mut buffer = TxBuffer::new(20, &dir);
        let a = TableId([1; 16]);
        let b = TableId([2; 16]);
        let pushed = [
            (a, rec(1, 8)),
            (b, rec(2, 8)),
            (a, rec(3, 8)),
            (a, rec(4, 8)),
        ];
        for (table, record) in &pushed {
            buffer.push(*table, record.clone()).expect("push");
        }
        assert_eq!(buffer.bytes(), 4 * 9);
        let drained = buffer.drain().expect("drain");
        let of = |table: TableId| {
            drained
                .iter()
                .find(|(t, _)| *t == table)
                .map(|(_, records)| records.clone())
                .expect("table present")
        };
        assert_eq!(of(a), vec![rec(1, 8), rec(3, 8), rec(4, 8)]);
        assert_eq!(of(b), vec![rec(2, 8)]);
        assert_eq!(buffer.bytes(), 0);
    }
}
