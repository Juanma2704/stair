// SPDX-License-Identifier: Apache-2.0
//! The TypeScript compiler's fixtures against apply's checks (P19.3 DD-2, PD8): every
//! `sdk/typescript/test/fixtures/declare/*/expected.json` decodes and passes the checks
//! of its synced tables, functions, schedules and views, so a compiler that prints what apply refuses fails here.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use stair_org::{OrgDocument, resolve};

use super::function::{ApplyTables, check_functions};
use super::retire::check_batch_inputs;
use super::schedule::check_schedules;

fn fixture_documents() -> Vec<PathBuf> {
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sdk/typescript/test/fixtures/declare");
    let mut found: Vec<PathBuf> = fs::read_dir(&root)
        .unwrap_or_else(|e| panic!("read {}: {e}", root.display()))
        .filter_map(Result::ok)
        .map(|entry| entry.path().join("expected.json"))
        .filter(|path| path.is_file())
        .collect();
    found.sort();
    found
}

#[tokio::test]
async fn declare_fixture_documents_pass_apply_checks() {
    let documents = fixture_documents();
    assert!(
        !documents.is_empty(),
        "no declare fixture holds an expected.json"
    );
    for path in documents {
        let text = fs::read_to_string(&path).expect("fixture reads");
        let document = OrgDocument::from_authored(&text)
            .unwrap_or_else(|e| panic!("{}: does not decode: {e}", path.display()));
        // The switch for `from` is read at apply, so a synced table resolves here as a new one.
        let document = resolve(&document, &BTreeMap::new())
            .unwrap_or_else(|e| panic!("{}: synced tables refused: {e}", path.display()))
            .document;
        let retiring = BTreeSet::new();
        if let Err(e) = check_functions(&ApplyTables {
            document: &document,
            retiring: &retiring,
        }) {
            panic!("{}: functions refused: {e}", path.display());
        }
        if let Err(e) = check_schedules(&document) {
            panic!("{}: schedules refused: {e}", path.display());
        }
        if let Err(e) = check_batch_inputs(&document).await {
            panic!("{}: views refused: {e}", path.display());
        }
    }
}
