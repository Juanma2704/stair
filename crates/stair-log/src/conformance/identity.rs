// SPDX-License-Identifier: Apache-2.0
use bytes::Bytes;

use super::{Check, ensure};
use crate::Position;

fn position(
    instance: &'static [u8],
    ordinal: &'static [u8],
    lineage: &'static [u8],
) -> Result<Position, String> {
    Position::new(
        Bytes::from_static(instance),
        Bytes::from_static(ordinal),
        Bytes::from_static(lineage),
    )
    .map_err(|error| format!("building a position failed: {error}"))
}

pub(super) fn lineage() -> Check {
    let base = position(b"i", b"o", b"a")?;
    let other = position(b"i", b"o", b"b")?;
    ensure(
        base.identity() == other.identity(),
        "positions that differ only in lineage must have equal identity",
    )?;
    Ok(())
}

pub(super) fn parts() -> Check {
    let base = position(b"i", b"o", b"a")?;
    ensure(
        base.identity() != position(b"j", b"o", b"a")?.identity()
            && base.identity() != position(b"i", b"p", b"a")?.identity(),
        "positions that differ in instance or ordinal must have different identity",
    )?;
    Ok(())
}
