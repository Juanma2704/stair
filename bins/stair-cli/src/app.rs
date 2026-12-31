// SPDX-License-Identifier: Apache-2.0
//! App commands (P19.8 D2, D3): the binary replaces itself with `node <sdk entry> <args>`, and
//! adds nothing to the environment except what D3 lists.

use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::command::{self, Runs};
use crate::{Env, Failure, refused};

/// The hand-off version both sides check before an app command starts.
pub(crate) const BRIDGE: u32 = 1;

/// The file of `stairlabs` that runs an app command.
const ENTRY: &str = "dist/deploy/cli.js";

/// The SDK flags that take the next word as their value.
const VALUE_FLAGS: [&str; 7] = [
    "--app",
    "--org",
    "--organization",
    "--cmd",
    "--start",
    "--dir",
    "--wait",
];

pub struct Sdk {
    entry: PathBuf,
}

/// Whether `words`, the arguments after the program name, name an app command.
pub fn is_app(words: &[String]) -> bool {
    words
        .first()
        .is_some_and(|verb| command::runs(&[verb]) == Some(Runs::App))
}

/// The flags of an app command as the SDK reads them: each name, with its value.
fn flags(words: &[String]) -> Vec<(&str, Option<&str>)> {
    let mut found = Vec::new();
    let mut words = words.iter().skip(1).map(String::as_str);
    while let Some(word) = words.next() {
        match word.split_once('=') {
            Some((name, value)) => found.push((name, Some(value))),
            None if VALUE_FLAGS.contains(&word) => found.push((word, words.next())),
            None => found.push((word, None)),
        }
    }
    found
}

/// `--dir` of an app command, which is where the SDK is looked for from.
pub fn folder(words: &[String]) -> Option<&str> {
    flags(words)
        .into_iter()
        .rev()
        .find_map(|(name, value)| (name == "--dir").then_some(value).flatten())
}

/// The message for an old `stair plan`, the config preview, which is now `config diff` (D4).
/// `plan` still exists, so only its old shapes are caught.
pub fn old_plan(words: &[String], dir: &Path) -> Option<&'static str> {
    if words.first().is_none_or(|verb| verb != "plan") {
        return None;
    }
    let old_shape = flags(words)
        .iter()
        .any(|(name, _)| matches!(*name, "--new" | "--output") || !name.starts_with('-'));
    let no_app = !dir
        .join(folder(words).unwrap_or("."))
        .join("stair.json")
        .exists();
    (old_shape || no_app).then_some(
        "`stair plan` previews an app deploy and needs stair.json. \
         To preview the config file, run `stair config diff`",
    )
}

/// Whether D3 gives this command the signed-in person: `deploy --as-admin`, which runs no
/// build.
pub fn wants_session(words: &[String]) -> bool {
    let flags = flags(words);
    let has = |flag: &str| flags.iter().any(|(name, _)| *name == flag);
    // The SDK refuses a switch with a value, so only the bare one counts.
    words.first().is_some_and(|verb| verb == "deploy")
        && flags.contains(&("--as-admin", None))
        && !has("--cmd")
}

/// The variables D3 adds; empty for every other command. A value the environment already holds
/// wins, and an empty one is not added.
pub fn added_env(
    words: &[String],
    set: &dyn Fn(&str) -> bool,
    session: &Env,
) -> Vec<(&'static str, String)> {
    if !wants_session(words) {
        return Vec::new();
    }
    [
        ("STAIR_URL", &session.url),
        ("STAIR_ADMIN_TOKEN", &session.token),
    ]
    .into_iter()
    .filter(|(key, value)| !value.is_empty() && !set(key))
    .map(|(key, value)| (key, value.clone()))
    .collect()
}

/// Walks up from `dir`, then tries `fallback`, the package that launched the binary. `Err` when
/// no SDK is there or its bridge differs.
pub fn find_sdk(dir: &Path, fallback: Option<&Path>) -> Result<Sdk, Failure> {
    let package = dir
        .ancestors()
        .map(|folder| folder.join("node_modules").join("stairlabs"))
        .chain(fallback.map(Path::to_path_buf))
        .find(|package| package.join("package.json").is_file())
        .ok_or_else(|| refused("stairlabs is not installed here: run `npm install stairlabs`"))?;
    let path = package.join("package.json");
    let manifest: Value = std::fs::read_to_string(&path)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .ok_or_else(|| refused(format!("{}: not a package.json", path.display())))?;
    let bridge = manifest["stairBridge"].as_u64();
    if bridge != Some(BRIDGE.into()) {
        return Err(refused(format!(
            "stairlabs {} has bridge version {}, and stair {} needs {BRIDGE}: install \
             matching versions (`npm install stairlabs`)",
            manifest["version"].as_str().unwrap_or("?"),
            bridge.map_or_else(|| "none".to_owned(), |bridge| bridge.to_string()),
            env!("CARGO_PKG_VERSION"),
        )));
    }
    Ok(Sdk {
        entry: package.join(ENTRY),
    })
}

/// Unix `exec`, so signals and the exit code need no relay (PD1); returns only on failure.
pub fn exec(sdk: &Sdk, words: &[String], add: &[(&str, String)]) -> Failure {
    let node = std::env::var_os("STAIR_NODE").unwrap_or_else(|| "node".into());
    let mut process = std::process::Command::new(node);
    process.arg(&sdk.entry).args(words);
    process.envs(add.iter().map(|(key, value)| (key, value)));
    #[cfg(unix)]
    let error = std::os::unix::process::CommandExt::exec(&mut process);
    #[cfg(not(unix))]
    let error = std::io::Error::other("app commands run on Linux and macOS only");
    refused(format!(
        "cannot start Node: {error}. App commands need Node and `npm install stairlabs`"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &str) -> Vec<String> {
        line.split(' ').map(str::to_owned).collect()
    }

    fn session() -> Env {
        Env {
            url: "http://saved".into(),
            token: "person".into(),
            by: String::new(),
        }
    }

    #[test]
    fn only_deploy_as_admin_gets_the_sign_in() {
        let added = added_env(&words("deploy --as-admin"), &|_| false, &session());
        assert_eq!(
            added,
            [
                ("STAIR_URL", "http://saved".to_owned()),
                ("STAIR_ADMIN_TOKEN", "person".to_owned()),
            ]
        );
        for line in [
            "deploy",
            "deploy --cmd next",
            "deploy --cmd --as-admin",
            "deploy --as-admin --cmd build",
            "deploy --as-admin --cmd=build",
            "deploy --as-admin=1",
            "plan --as-admin",
            "test --as-admin",
            "dev",
            "logs",
            "init",
            "new app",
        ] {
            assert!(
                added_env(&words(line), &|_| false, &session()).is_empty(),
                "{line}"
            );
        }
    }

    #[test]
    fn a_value_in_the_environment_wins() {
        let added = added_env(
            &words("deploy --as-admin"),
            &|key| key == "STAIR_URL",
            &session(),
        );
        assert_eq!(added, [("STAIR_ADMIN_TOKEN", "person".to_owned())]);
    }

    #[test]
    fn the_nearest_sdk_is_checked_for_its_bridge() {
        let root = std::env::temp_dir().join(format!("stair-app-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let inner = root.join("a/b");
        std::fs::create_dir_all(&inner).unwrap();
        let install = |base: &Path, manifest: &str| {
            let package = base.join("node_modules/stairlabs");
            std::fs::create_dir_all(&package).unwrap();
            std::fs::write(package.join("package.json"), manifest).unwrap();
            package
        };

        let error = find_sdk(&inner, None).err().unwrap().to_string();
        assert!(error.contains("npm install stairlabs"), "{error}");

        let launcher = install(&root.join("global"), r#"{"stairBridge":1}"#);
        let sdk = find_sdk(&inner, Some(&launcher)).ok().unwrap();
        assert_eq!(sdk.entry, launcher.join(ENTRY));

        let project = install(&root, r#"{"stairBridge":1}"#);
        let sdk = find_sdk(&inner, Some(&launcher)).ok().unwrap();
        assert_eq!(sdk.entry, project.join(ENTRY));

        install(&root.join("a"), r#"{"version":"9.0.0","stairBridge":2}"#);
        let error = find_sdk(&inner, None).err().unwrap().to_string();
        assert!(
            error.contains("9.0.0") && error.contains("needs 1"),
            "{error}"
        );
        std::fs::remove_dir_all(&root).unwrap();
    }
}
