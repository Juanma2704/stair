// SPDX-License-Identifier: Apache-2.0
use prost::Message;
use sha2::{Digest, Sha256};

use crate::layout::LakeLayout;
use crate::value::Cell;
use crate::wire::{LakeRecord, WireCell};

/// Lowercase hex SHA-256 over the selected cells, framed as a cells-only `LakeRecord` (D-U1-3).
pub fn append_only_digest(layout: &LakeLayout, cells: &[Cell]) -> [u8; 64] {
    let inputs = layout.record_id_inputs();
    let mut selected = Vec::with_capacity(cells.len());
    for cell in cells {
        if inputs.is_empty() || inputs.contains(&cell.column) {
            // shortcut: clone of the selected cells per AppendOnly put; switch to hand framing only if a Table API profile shows the clone matters.
            selected.push(WireCell::from(cell));
        }
    }
    selected.sort_by_key(|cell| cell.column);
    let body = LakeRecord {
        cells: selected,
        ..LakeRecord::default()
    }
    .encode_to_vec();
    let mut hash = [0u8; 32];
    hash.copy_from_slice(Sha256::digest(body).as_slice());
    lowercase_hex(&hash)
}

fn lowercase_hex(hash: &[u8; 32]) -> [u8; 64] {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = [0u8; 64];
    for (index, byte) in hash.iter().enumerate() {
        out[index * 2] = HEX[usize::from(byte >> 4)];
        out[index * 2 + 1] = HEX[usize::from(byte & 0x0f)];
    }
    out
}
