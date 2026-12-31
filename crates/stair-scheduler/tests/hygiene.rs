// SPDX-License-Identifier: Apache-2.0
//! Dependency hygiene: §1's purity law must fail `cargo test`, not a lint-only step.

use std::path::PathBuf;

#[test]
fn cargo_toml_denies_impure_runtime_deps() {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let text = std::fs::read_to_string(&manifest)
        .unwrap_or_else(|e| panic!("read {}: {e}", manifest.display()));

    let deps = table_body(&text, "dependencies");
    for forbidden in ["tokio", "tracing", "rand", "chrono"] {
        assert!(
            !dep_key_present(deps, forbidden),
            "{forbidden} must not appear under [dependencies] in stair-scheduler (P-1 / §1)"
        );
    }

    assert!(
        text.contains("default-features = false"),
        "twox-hash must disable default features so the `random`/`rand` feature is not pulled"
    );
}

fn table_body<'a>(toml: &'a str, table: &str) -> &'a str {
    let header = format!("[{table}]");
    let start = toml
        .find(&header)
        .unwrap_or_else(|| panic!("missing {header}"));
    let rest = &toml[start + header.len()..];
    match rest.find("\n[") {
        Some(end) => &rest[..end],
        None => rest,
    }
}

fn dep_key_present(body: &str, name: &str) -> bool {
    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(key) = line.split('=').next()
            && key.trim() == name
        {
            return true;
        }
    }
    false
}
