// SPDX-License-Identifier: Apache-2.0
//! The built binary running app commands through a local `stairlabs` (P19.8 D2, D3). The SDK
//! here is a stand-in whose entry prints what it was started with. Needs `node` on `PATH`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// Prints its arguments and every `STAIR_*` variable, and exits with `FAKE_EXIT`.
const ENTRY: &str = r#"
const stair = Object.entries(process.env).filter(([key]) => key.startsWith("STAIR_"));
console.log(JSON.stringify({ args: process.argv.slice(2), env: Object.fromEntries(stair.sort()) }));
process.exit(Number(process.env.FAKE_EXIT ?? 0));
"#;

/// An app folder with the SDK installed, and a saved sign-in outside it.
fn app(name: &str) -> (PathBuf, PathBuf) {
    let root = std::env::temp_dir().join(format!("stair-bin-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let (project, config) = (root.join("app"), root.join("config"));
    let package = project.join("node_modules/stairlabs");
    fs::create_dir_all(package.join("dist/deploy")).unwrap();
    fs::write(
        package.join("package.json"),
        r#"{"type":"module","stairBridge":1}"#,
    )
    .unwrap();
    fs::write(package.join("dist/deploy/cli.js"), ENTRY).unwrap();
    fs::create_dir_all(&config).unwrap();
    fs::write(
        config.join("profiles.toml"),
        "current = \"default\"\n[profiles.default]\nurl = \"http://saved.invalid\"\ntoken = \"person-token\"\n",
    )
    .unwrap();
    (project, config)
}

fn stair(dir: &Path, config: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_stair"))
        .args(args)
        .current_dir(dir)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("STAIR_CONFIG_DIR", config)
        .envs(env.iter().copied())
        .output()
        .unwrap()
}

fn seen(output: &Output) -> serde_json::Value {
    serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&output.stderr)))
}

#[test]
fn an_app_command_runs_in_the_sdk_with_nothing_added() {
    let (project, config) = app("plain");
    let dir = config.to_str().unwrap();
    for args in [
        &["test"][..],
        &["dev"][..],
        &["logs"][..],
        &["deploy"][..],
        &["deploy", "--cmd", "next build --no-lint"][..],
    ] {
        let output = stair(&project, &config, args, &[]);
        assert_eq!(output.status.code(), Some(0), "{args:?}");
        let seen = seen(&output);
        assert_eq!(seen["args"], serde_json::json!(args), "{args:?}");
        assert_eq!(
            seen["env"],
            serde_json::json!({ "STAIR_CONFIG_DIR": dir }),
            "{args:?}"
        );
    }
}

#[test]
fn deploy_as_admin_gets_the_saved_sign_in_and_only_for_its_server() {
    let (project, config) = app("admin");
    let args = ["deploy", "--as-admin"];

    let env = seen(&stair(&project, &config, &args, &[]))["env"].clone();
    assert_eq!(env["STAIR_URL"], "http://saved.invalid");
    assert_eq!(env["STAIR_ADMIN_TOKEN"], "person-token");

    let given = [("STAIR_ADMIN_TOKEN", "mine")];
    let env = seen(&stair(&project, &config, &args, &given))["env"].clone();
    assert_eq!(env["STAIR_ADMIN_TOKEN"], "mine");

    let elsewhere = [("STAIR_URL", "http://other.invalid")];
    let env = seen(&stair(&project, &config, &args, &elsewhere))["env"].clone();
    assert_eq!(env["STAIR_URL"], "http://other.invalid");
    assert!(env.get("STAIR_ADMIN_TOKEN").is_none(), "{env}");
}

#[test]
fn the_exit_code_passes_through_and_the_sdk_is_found_from_dir() {
    let (project, config) = app("exit");
    let outside = project.parent().unwrap();

    let args = ["deploy", "--dir", "app"];
    let output = stair(outside, &config, &args, &[("FAKE_EXIT", "7")]);
    assert_eq!(output.status.code(), Some(7));

    let output = stair(outside, &config, &["test"], &[]);
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("npm install stairlabs"), "{error}");
}

#[test]
fn an_old_plan_names_config_diff() {
    let (project, config) = app("plan");
    for args in [&["plan"][..], &["plan", "--new"][..]] {
        let output = stair(&project, &config, args, &[]);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("stair config diff"), "{error}");
    }
    fs::write(project.join("stair.json"), "{}").unwrap();
    let output = stair(&project, &config, &["plan"], &[]);
    assert_eq!(seen(&output)["args"], serde_json::json!(["plan"]));
}
