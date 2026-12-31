// SPDX-License-Identifier: Apache-2.0
//! P6.2 D11 / P6.1 E12 fence: no Stair server decrypts.
//!
//! The live path that waited for Ingest to create `staging.{t}` has no subject
//! after P2.11 D7. Ticket 6 owns the new live proofs. The walker remains.

use std::fs;
use std::path::{Path, PathBuf};

#[test]
fn no_server_decrypt_call_site() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root");
    let mut hits = Vec::new();
    walk_rs_for_decrypt(&root, &root, &mut hits);
    assert!(
        hits.is_empty(),
        "decrypt_field / FieldReader must not appear outside tests except allowlisted paths:\n{}",
        hits.join("\n")
    );
}

fn walk_rs_for_decrypt(root: &Path, dir: &Path, hits: &mut Vec<String>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if path.is_dir() {
            if matches!(
                name.as_ref(),
                "target" | ".git" | "graphify-out" | "node_modules" | "inspiration"
            ) {
                continue;
            }
            walk_rs_for_decrypt(root, &path, hits);
            continue;
        }
        if !name.ends_with(".rs") {
            continue;
        }
        let rel = path.strip_prefix(root).unwrap_or(&path);
        let rel_s = rel.to_string_lossy().replace('\\', "/");
        if rel_s.contains("/tests/") || name.ends_with("_tests.rs") {
            continue;
        }
        if rel_s == "crates/stair-stream/src/crypto.rs"
            || rel_s == "crates/stair-stream/src/lib.rs"
            || rel_s.starts_with("bins/stair-decrypt/")
        {
            continue;
        }
        let Ok(src) = fs::read_to_string(&path) else {
            continue;
        };
        let mut in_test = false;
        for (i, line) in src.lines().enumerate() {
            if line.contains("#[cfg(test)]") {
                in_test = true;
            }
            if in_test {
                continue;
            }
            if line.contains("decrypt_field") || line.contains("FieldReader") {
                hits.push(format!("{}:{}", rel_s, i + 1));
            }
        }
    }
}
