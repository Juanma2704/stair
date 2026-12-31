<!-- SPDX-License-Identifier: Apache-2.0 -->
# Third-party notices

Stair is Apache-2.0 (see `LICENSE` and `NOTICE`). This file lists what it
bundles or links beyond the crates.io dependency graph that `cargo deny check
licenses` covers.

## Bundled source and git dependencies

| Component | License | Source | Notice |
|-----------|---------|--------|--------|
| iceberg-rust (Stair's fork of the RisingWave fork) | Apache-2.0 | `<OWNER: iceberg-rust fork URL>`, pinned in `Cargo.toml` by ticket 15 | `NOTICE` carries the Apache Software Foundation notice. |
| iceberg-compaction-core (nimtable) | Apache-2.0 | https://github.com/nimtable/iceberg-compaction, rev `65998fe` | The repository has no NOTICE file; the crate has no `license` field, so `deny.toml` clarifies it. |

## Bundled in the release image

| Component | License | Notice |
|-----------|---------|--------|
| Lakekeeper (binary, pinned by digest) | Apache-2.0 | `/usr/share/doc/stair/third-party/lakekeeper/` holds its `LICENSE` and any `NOTICE` from the pinned tag (A1-D9). Tickets 18 and 24 add the files and the SBOM entry with version and digest. |

## Crates with a license outside the permissive list

`deny.toml` names each one (F2):

| Crate | License |
|-------|---------|
| `webpki-roots`, `webpki-root-certs` | CDLA-Permissive-2.0 |
| `libbz2-rs-sys` | bzip2-1.0.6 |
| `r-efi` | MIT OR Apache-2.0 OR LGPL-2.1-or-later (the MIT option applies) |
