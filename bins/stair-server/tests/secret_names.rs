// SPDX-License-Identifier: Apache-2.0
//! Only `stair-bridge` spells the control-token secret names; every role imports the constants.

use std::path::{Path, PathBuf};

const BANNED: [&str; 3] = [
    "\"control-token\"",
    "\"control-token-worker\"",
    "\"control-token-table-api\"",
];

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn control_token_names_use_constants() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let bridge = root.join("crates/stair-bridge");
    let mut files = Vec::new();
    rust_files(&root.join("bins"), &mut files);
    rust_files(&root.join("crates"), &mut files);

    let offenders: Vec<_> = files
        .iter()
        .filter(|file| !file.starts_with(&bridge))
        .filter(|file| {
            let text = std::fs::read_to_string(file).expect("read source");
            BANNED.iter().any(|name| text.contains(name))
        })
        .collect();

    assert!(
        offenders.is_empty(),
        "literal control-token name in {offenders:?}"
    );
}
