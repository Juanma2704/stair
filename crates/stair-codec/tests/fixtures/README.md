# Key fixtures

`keys.txt` holds the V5 composite-key vectors. Each expected byte string was written from D-U1-2, then hex-encoded. It was not printed by `stair-codec`.

Every vector is one JSON object, no whitespace, members in declared key order. Column `1` is `Varchar` (a JSON string). Column `2` is `Bigint` (a JSON number). String escapes are only `"`, `\`, and the named controls; other controls below U+0020 use `\u00xx` with lowercase hex. U+007F, non-ASCII scalars, and `/` are raw UTF-8.

| Name | Column 1 value | Column 2 | Key text |
|---|---|---|---|
| `quote` | `a"b` | `1` | `{"1":"a\"b","2":1}` |
| `backslash` | `a\b` | `1` | `{"1":"a\\b","2":1}` |
| `controls` | U+0008 U+000C U+000A U+000D U+0009 | `1` | `{"1":"\b\f\n\r\t","2":1}` |
| `low_controls` | U+0001 U+001F | `1` | `{"1":"\u0001\u001f","2":1}` |
| `delete` | U+007F | `1` | `{"1":` + byte `7F` + `","2":1}` |
| `non_ascii` | U+00E9 (`é`, UTF-8 `C3 A9`) | `1` | `{"1":"é","2":1}` |
| `slash` | `a/b` | `1` | `{"1":"a/b","2":1}` |
| `s_u1_1` | `a"b\c` + U+000A + U+0001 | `-7` | `{"1":"a\"b\\c\n\u0001","2":-7}` |

`s_u1_1` is the composite example in D-U1-2.

## Digest fixtures

`digest_inputs.hex` and `digest_all.hex` are copied byte for byte from `obsidian/stair/research/phase-12/spikes/S-U1-1/fixtures/`. Each file is 64 lowercase hex characters and one trailing newline. They were not printed by `stair-codec`.

The spike hashed the prost bytes of a `LakeRecord` that carries only `cells` (`record_id` in the spike). `lr_id` and `arrived_at_us` are not part of the digest. Cell values are the `keyless_identity_and_tombstone` inputs in the spike's `tests/obligations.rs`.

| File | `record_id_inputs` | Cells |
|---|---|---|
| `digest_inputs.hex` | `[1]` | column 1 `Varchar` `evt-1`, column 2 `Bigint` `1` |
| `digest_all.hex` | empty (every cell) | the same two cells |

## Put fixtures

`golden_put.hex` is copied byte for byte from `obsidian/stair/research/phase-12/spikes/S-U1-1/fixtures/golden_put.hex`. It was not printed by `stair-codec`.

The spike inputs, from `tests/obligations.rs` `round_trip_is_canonical_and_golden`: `lr_id` sixteen `0x07` bytes, `schema_version` 1, `arrived_at_us` `1793880000000000`, key column 1 `Varchar` `eu`. The other cells are column 2 `Bigint` 42, column 3 `DoublePrecision` 1.5, column 4 `Timestamp` and column 5 `Timestamptz` at the same arrival time, column 6 `Boolean` true. The product writer stores `layout.revision()` in `schema_version`, so the test layout revision is 1.

`put_vectors.txt` holds three more vectors. Each value is `0x01` plus a hand-assembled `LakeRecord`: table tag `0x0a` and sixteen `0x07` bytes, `schema_version` 1 (`10 01`), `arrived_at_us` 1 as an `sfixed64` (`19` then eight bytes), then one length-delimited cell per column in id order. Cell tags are the D-U1-4 numbers (`bigint` 3, `double` 4, `varchar` 5, `boolean` 6, `timestamp` 8, `timestamptz` 9).

| Name | Key | Value cells |
|---|---|---|
| `all_types` | `a` | every format-1 type: `Varchar` `a`, `Bigint` -7 (zigzag `0x0d`), `DoublePrecision` 1.0, `Timestamp` 1, `Timestamptz` 1, `Boolean` true |
| `nan` | `a` | the same row, except the double is the canonical NaN `0x7FF8000000000000` (little-endian `00 00 00 00 00 00 f8 7f`). The test feeds a different NaN payload. |
| `append_only` | the 64 ASCII bytes of `digest_inputs.hex` (the line in `put_vectors.txt` is the hex of those bytes) | column 1 `Varchar` `evt-1`. `record_id_inputs` is `[1]`, so the key is that fixture. |

## New-type put vectors (D-U1-4 pass 5)

The `ct_*` rows of `put_vectors.txt` are hand-derived, not printed by `stair-codec`. Layout: `Upsert`, key column 1 `Varchar` `a` (the same first cell as `all_types`: `22 05 08 01 2a 01 61`), column 2 nullable of the type under test. `arrived_at_us` is 1. Each row is the `all_types` prefix, then the column 2 cell `22 <len> 08 02 <tag+wire> <payload>`.

| Row | Value | Derivation of the column 2 cell |
|---|---|---|
| `ct_integer_min` | `i32::MIN` | tag 2 varint = `0x10`. Zigzag of -2147483648 is 4294967295 = `0xFFFFFFFF`, varint `ff ff ff ff 0f`. Length 8. |
| `ct_integer_max` | `i32::MAX` | Zigzag of 2147483647 is 4294967294, varint `fe ff ff ff 0f`. Length 8. |
| `ct_text_ascii` | `hi` | tag 7, wire type 2 = `0x3a`, length 2, `68 69`. Length 6. |
| `ct_text_multibyte` | `é` | `3a 02 c3 a9`. Length 6. |
| `ct_bytea_empty` | empty | tag 10, wire type 2 = `0x52`, length 0 (a oneof always writes its field). Length 4. |
| `ct_bytea_ff00ff` | `ff 00 ff` | `52 03 ff 00 ff`. Length 7. |

Refusal inputs in `golden.rs` use the same prefix: an `Integer` cell of 2147483648 is zigzag 4294967296, varint `80 80 80 80 10`; a non-minimal zero is `10 80 00`; tag 2 with wire type 2 is `12`.
