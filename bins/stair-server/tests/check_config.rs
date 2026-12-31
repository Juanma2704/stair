// SPDX-License-Identifier: Apache-2.0
//! A3-D4 and A3-D6 through the real binary: `check-config` lists problems and exits non-zero, and a
//! start with a missing or invalid secret stops naming it and writes nothing.

use std::path::{Path, PathBuf};
use std::process::Command;

use stair_bridge::{CONTROL_TOKEN_TABLE_API, CONTROL_TOKEN_WORKER};

const CREDENTIAL_KEY: &str = "credential-key";
/// 32 zero bytes, standard base64 with padding.
const KEY: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
const KEY_31_BYTES: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==";
const MARKER: &str = "marker-7c1e";
const EXIT_CONFIG: i32 = 2;

/// A scratch directory with a secrets folder and an empty working directory, so no `.env` of the
/// repository is found. It removes itself.
struct Scratch {
    root: PathBuf,
}

impl Scratch {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!("stair-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("secrets")).expect("secrets dir");
        std::fs::create_dir_all(root.join("cwd")).expect("cwd");
        Self { root }
    }

    fn secrets(&self) -> PathBuf {
        self.root.join("secrets")
    }

    fn write(&self, name: &str, value: &str) {
        std::fs::write(self.secrets().join(name), value).expect("secret");
    }

    fn write_valid(&self) {
        self.write(CREDENTIAL_KEY, KEY);
        self.write(CONTROL_TOKEN_WORKER, "worker-token-0001");
        self.write(CONTROL_TOKEN_TABLE_API, "table-api-token-0002");
    }

    /// Runs `stair-server args` with nothing but `env` and this scratch's secrets folder.
    fn run(&self, args: &[&str], env: &[(&str, &str)]) -> Run {
        let output = Command::new(env!("CARGO_BIN_EXE_stair-server"))
            .args(args)
            .env_clear()
            .env("STAIR_SECRETS_DIR", self.secrets())
            .envs(env.iter().copied())
            .current_dir(self.root.join("cwd"))
            .output()
            .expect("run stair-server");
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        Run {
            code: output.status.code(),
            stdout: text(&output.stdout),
            stderr: text(&output.stderr),
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

struct Run {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

impl Run {
    fn everything(&self) -> String {
        format!("{}\n{}", self.stdout, self.stderr)
    }

    fn problems(&self) -> Vec<&str> {
        self.stdout
            .lines()
            .filter(|line| line.starts_with("problem: "))
            .collect()
    }
}

/// A `dev` stack that is valid apart from what a test removes.
const CLEAN_ENV: [(&str, &str); 4] = [
    ("STAIR_DEPLOYMENT", "dev"),
    ("STAIR_AUTH_MODE", "off"),
    ("STAIR_CATALOG_URL", "sqlite::memory:"),
    ("STAIR_TABLE_API_ORG_URL", "http://127.0.0.1:6601"),
];

fn files_in(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir)
        .expect("read dir")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect()
}

/// BU-V19: no problem exits 0 and prints none; a problem exits non-zero and prints its line.
#[test]
fn check_config_exits_non_zero_exactly_when_it_prints_a_problem() {
    let clean = Scratch::new("check-clean");
    clean.write_valid();
    let run = clean.run(&["check-config"], &CLEAN_ENV);
    assert_eq!(run.code, Some(0), "{}", run.everything());
    assert!(run.problems().is_empty(), "{}", run.stdout);
    assert!(run.stdout.contains("STAIR_AUTH_MODE=off"), "{}", run.stdout);

    let broken = Scratch::new("check-broken");
    broken.write_valid();
    broken.write(CREDENTIAL_KEY, KEY_31_BYTES);
    let run = broken.run(&["check-config"], &CLEAN_ENV);
    assert_eq!(run.code, Some(EXIT_CONFIG), "{}", run.everything());
    assert_eq!(run.problems().len(), 1, "{}", run.stdout);
    assert!(run.problems()[0].contains(CREDENTIAL_KEY), "{}", run.stdout);
}

/// `--role` fills no defaults: a bare worker lists its variable and its secret in one run.
#[test]
fn check_config_role_flag_lists_every_gap_of_the_role() {
    let scratch = Scratch::new("check-role");
    let run = scratch.run(&["check-config", "--role", "worker"], &[]);
    assert_eq!(run.code, Some(EXIT_CONFIG), "{}", run.everything());
    let problems = run.problems().join("\n");
    assert!(problems.contains("STAIR_CONTROLLER_ADDR"), "{problems}");
    assert!(problems.contains(CONTROL_TOKEN_WORKER), "{problems}");
    assert!(!problems.contains(CREDENTIAL_KEY), "{problems}");
}

/// BU-V16: an invalid key and two equal tokens, all holding a marker, never reach any output.
#[test]
fn check_config_output_holds_no_secret_value() {
    let scratch = Scratch::new("check-marker");
    scratch.write(CREDENTIAL_KEY, MARKER);
    scratch.write(CONTROL_TOKEN_WORKER, MARKER);
    scratch.write(CONTROL_TOKEN_TABLE_API, MARKER);
    let run = scratch.run(&["check-config"], &CLEAN_ENV);
    assert_eq!(run.code, Some(EXIT_CONFIG), "{}", run.everything());
    assert_eq!(run.problems().len(), 2, "{}", run.stdout);
    assert!(!run.everything().contains(MARKER), "{}", run.everything());
}

/// BU-V17: an invalid secret stops the `all` start naming its file, and the file stays as it was.
#[test]
fn check_config_all_start_stops_on_an_invalid_secret_and_leaves_it() {
    let short_key = Scratch::new("start-key");
    short_key.write_valid();
    short_key.write(CREDENTIAL_KEY, KEY_31_BYTES);
    let run = short_key.run(&["all"], &CLEAN_ENV);
    assert_eq!(run.code, Some(EXIT_CONFIG), "{}", run.everything());
    assert!(
        run.everything().contains(CREDENTIAL_KEY),
        "{}",
        run.everything()
    );
    let kept = std::fs::read_to_string(short_key.secrets().join(CREDENTIAL_KEY)).expect("key");
    assert_eq!(kept, KEY_31_BYTES);

    let equal = Scratch::new("start-equal");
    equal.write_valid();
    equal.write(CONTROL_TOKEN_WORKER, "same-token-0003");
    equal.write(CONTROL_TOKEN_TABLE_API, "same-token-0003");
    let run = equal.run(&["all"], &CLEAN_ENV);
    assert_eq!(run.code, Some(EXIT_CONFIG), "{}", run.everything());
    assert!(
        run.everything().contains(CONTROL_TOKEN_TABLE_API),
        "{}",
        run.everything()
    );
    let kept =
        std::fs::read_to_string(equal.secrets().join(CONTROL_TOKEN_TABLE_API)).expect("token");
    assert_eq!(kept, "same-token-0003");
}

/// BU-V18: `all` and each role on an empty directory stop naming the first missing secret and
/// create nothing, in the secrets folder or the working directory.
#[test]
fn no_secret_created_when_a_start_finds_the_directory_empty() {
    let cases = [
        (&["all"][..], CREDENTIAL_KEY),
        (&["controller"], CREDENTIAL_KEY),
        (&["worker"], CONTROL_TOKEN_WORKER),
        (&["table-api"], CONTROL_TOKEN_TABLE_API),
        (&["check-config"], CREDENTIAL_KEY),
    ];
    for (args, first_missing) in cases {
        let scratch = Scratch::new("start-empty");
        let run = scratch.run(args, &CLEAN_ENV);
        assert_eq!(
            run.code,
            Some(EXIT_CONFIG),
            "{args:?}: {}",
            run.everything()
        );
        assert!(
            run.everything().contains(first_missing),
            "{args:?}: {}",
            run.everything()
        );
        assert!(files_in(&scratch.secrets()).is_empty(), "{args:?}");
        assert!(files_in(&scratch.root.join("cwd")).is_empty(), "{args:?}");
    }
}
