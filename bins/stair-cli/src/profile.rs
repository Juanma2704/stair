// SPDX-License-Identifier: Apache-2.0
//! Saved logins: `~/.config/stair/profiles.toml`, mode 0600. A profile is a URL, a token (or
//! the command that prints one) and a default project. It fills `STAIR_URL`, `STAIR_TOKEN` and `STAIR_ORG` when the environment
//! does not set them, so every other command reads one source.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use toml::{Table, Value};

use crate::device::{self, DeviceLogin, Issuer};
use crate::project::Project;

pub const FILE: &str = "profiles.toml";
const LOCK: &str = "profiles.toml.lock";
const TMP: &str = "profiles.toml.tmp";
const CURRENT: &str = "current";
const PROFILES: &str = "profiles";
/// A saved access token with this many seconds left or fewer is refreshed.
const FRESH_SECONDS: u64 = 60;
const DEVICE_KEYS: [&str; 6] = [
    "device_url",
    "token_url",
    "client_id",
    "refresh_token",
    "access_token",
    "expires_at",
];

pub struct Profile {
    pub url: String,
    pub token: String,
    pub token_command: Option<String>,
    pub device: Option<DeviceLogin>,
    /// Saved as `org` (the id) and `project_name`.
    pub project: Option<Project>,
}

/// Where the bearer token comes from, in D8 order.
pub enum Source {
    Token(String),
    Command(String),
    Device { dir: PathBuf, name: String },
    Nothing,
}

/// `STAIR_TOKEN`, then `STAIR_TOKEN_COMMAND`, then the profile's one source. `dir` is where
/// the profile lives.
pub fn source(
    env: &dyn Fn(&str) -> Option<String>,
    saved: Option<(&str, &Profile)>,
    dir: &Path,
) -> Source {
    let set = |key: &str| env(key).filter(|value| !value.is_empty());
    if let Some(token) = set("STAIR_TOKEN") {
        return Source::Token(token);
    }
    if let Some(command) = set("STAIR_TOKEN_COMMAND") {
        return Source::Command(command);
    }
    let Some((name, profile)) = saved else {
        return Source::Nothing;
    };
    if profile.device.is_some() {
        return Source::Device {
            dir: dir.to_owned(),
            name: name.to_owned(),
        };
    }
    match (&profile.token_command, &profile.token) {
        (Some(command), _) => Source::Command(command.clone()),
        (None, token) if !token.is_empty() => Source::Token(token.clone()),
        _ => Source::Nothing,
    }
}

impl Source {
    /// `Err` is the command's or the issuer's message; no request follows it.
    pub fn token(&self, issuer: &dyn Issuer) -> Result<Option<String>, String> {
        self.token_at(issuer, device::unix_now())
    }

    /// [`Self::token`] at a given time, so a test needs no clock.
    pub fn token_at(&self, issuer: &dyn Issuer, now: u64) -> Result<Option<String>, String> {
        match self {
            Source::Token(token) => Ok(Some(token.clone())),
            Source::Command(command) => run_command(command).map(Some),
            Source::Device { dir, name } => device_token(dir, name, issuer, now, false).map(Some),
            Source::Nothing => Ok(None),
        }
    }

    /// After a 401: a new token from a command or a forced refresh; `None` for a fixed token.
    pub fn renew(&self, issuer: &dyn Issuer) -> Option<Result<String, String>> {
        match self {
            Source::Command(command) => Some(run_command(command)),
            Source::Device { dir, name } => {
                Some(device_token(dir, name, issuer, device::unix_now(), true))
            }
            Source::Token(_) | Source::Nothing => None,
        }
    }
}

/// The saved access token while it has more than a minute left; else one refresh under the lock.
/// A second process re-reads under the lock and finds the first one's token fresh.
fn device_token(
    dir: &Path,
    name: &str,
    issuer: &dyn Issuer,
    now: u64,
    force: bool,
) -> Result<String, String> {
    let fresh = |saved: &DeviceLogin| saved.expires_at > now + FRESH_SECONDS;
    if !force
        && let Some((_, profile)) = load(dir, Some(name))?
        && let Some(saved) = profile.device
        && fresh(&saved)
    {
        return Ok(saved.access_token);
    }
    update(dir, |table| {
        let entry = table
            .get_mut(PROFILES)
            .and_then(|profiles| profiles.get_mut(name))
            .and_then(Value::as_table_mut)
            .ok_or("no such profile")?;
        let saved = device_of(name, entry)?.ok_or(device::SESSION_EXPIRED)?;
        if !force && fresh(&saved) {
            return Ok(saved.access_token);
        }
        let renewed = device::refresh(issuer, &saved, now)?;
        put_device(entry, &renewed);
        Ok(renewed.access_token)
    })
}

/// Runs `sh -c <command>` with no input. The token is its one trimmed line of output.
pub fn run_command(command: &str) -> Result<String, String> {
    let output = std::process::Command::new("sh")
        .args(["-c", command])
        .stdin(std::process::Stdio::null())
        .output()
        .map_err(|error| format!("token command: {error}"))?;
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    let failed = |why: &str| {
        Err(if stderr.is_empty() {
            why.to_owned()
        } else {
            stderr.clone()
        })
    };
    if !output.status.success() {
        return failed("token command failed");
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let token = stdout.trim();
    if token.is_empty() {
        return failed("token command printed nothing");
    }
    if token.lines().count() > 1 {
        return failed("token command printed more than one line");
    }
    Ok(token.to_owned())
}

/// The directory that holds `profiles.toml` and the REPL history.
pub fn config_dir(env: &dyn Fn(&str) -> Option<String>) -> Option<PathBuf> {
    if let Some(dir) = env("STAIR_CONFIG_DIR") {
        return Some(PathBuf::from(dir));
    }
    if let Some(dir) = env("XDG_CONFIG_HOME") {
        return Some(PathBuf::from(dir).join("stair"));
    }
    env("HOME").map(|home| PathBuf::from(home).join(".config").join("stair"))
}

/// The API URL `install.sh` saved in `default_url`, so a first `stair login` needs no URL.
pub fn default_url(dir: &Path) -> Option<String> {
    let text = fs::read_to_string(dir.join("default_url")).ok()?;
    let url = text.trim();
    (!url.is_empty()).then(|| url.to_owned())
}

fn read(dir: &Path) -> Table {
    fs::read_to_string(dir.join(FILE))
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or_default()
}

/// Locks `profiles.toml.lock`, reads the table, applies `change`, and writes by rename. The
/// lock file is never renamed or deleted, so every writer waits on the same inode (PD6). A
/// `change` that fails writes nothing.
fn update<T>(
    dir: &Path,
    change: impl FnOnce(&mut Table) -> Result<T, String>,
) -> Result<T, String> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder
        .create(dir)
        .map_err(|error| format!("{}: {error}", dir.display()))?;
    let lock = private_file(&dir.join(LOCK), false)?;
    lock.lock()
        .map_err(|error| format!("{}: {error}", dir.join(LOCK).display()))?;
    let mut table = read(dir);
    let out = change(&mut table)?;
    let tmp = dir.join(TMP);
    let mut file = private_file(&tmp, true)?;
    file.write_all(table.to_string().as_bytes())
        .map_err(|error| format!("{}: {error}", tmp.display()))?;
    fs::rename(&tmp, dir.join(FILE))
        .map_err(|error| format!("{}: {error}", dir.join(FILE).display()))?;
    Ok(out)
}

/// Opens `path` for writing, mode 0600 even when an older, wider file is there.
fn private_file(path: &Path, truncate: bool) -> Result<fs::File, String> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(truncate);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let file = options
        .open(path)
        .map_err(|error| format!("{}: {error}", path.display()))?;
    #[cfg(unix)]
    file.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(0o600))
        .map_err(|error| format!("{}: {error}", path.display()))?;
    Ok(file)
}

fn text(value: &Value, key: &str) -> Option<String> {
    value.get(key)?.as_str().map(str::to_owned)
}

/// The device login of an entry; `None` when it holds no device key. An entry with some of
/// the keys, or a clear-text issuer URL, is refused: an edited file cannot downgrade it.
fn device_of(name: &str, entry: &Table) -> Result<Option<DeviceLogin>, String> {
    if DEVICE_KEYS.iter().all(|key| !entry.contains_key(*key)) {
        return Ok(None);
    }
    let value = Value::Table(entry.clone());
    let incomplete =
        || format!("profile '{name}' has a broken device login; run stair login again");
    let saved = DeviceLogin {
        device_url: text(&value, "device_url").ok_or_else(incomplete)?,
        token_url: text(&value, "token_url").ok_or_else(incomplete)?,
        client_id: text(&value, "client_id").ok_or_else(incomplete)?,
        refresh_token: text(&value, "refresh_token").ok_or_else(incomplete)?,
        access_token: text(&value, "access_token").ok_or_else(incomplete)?,
        expires_at: value
            .get("expires_at")
            .and_then(Value::as_integer)
            .and_then(|seconds| u64::try_from(seconds).ok())
            .ok_or_else(incomplete)?,
        email: text(&value, "email"),
    };
    device::https_or_loopback(&saved.device_url)?;
    device::https_or_loopback(&saved.token_url)?;
    Ok(Some(saved))
}

fn put_device(entry: &mut Table, saved: &DeviceLogin) {
    let text = |value: &str| Value::String(value.to_owned());
    entry.insert("device_url".into(), text(&saved.device_url));
    entry.insert("token_url".into(), text(&saved.token_url));
    entry.insert("client_id".into(), text(&saved.client_id));
    entry.insert("refresh_token".into(), text(&saved.refresh_token));
    entry.insert("access_token".into(), text(&saved.access_token));
    entry.insert(
        "expires_at".into(),
        Value::Integer(i64::try_from(saved.expires_at).unwrap_or(i64::MAX)),
    );
    if let Some(email) = &saved.email {
        entry.insert("email".into(), text(email));
    }
}

/// The named profile, or the current one. `None` when there is none; `Err` when the entry is
/// refused (two token sources, or a broken or clear-text device login).
pub fn load(dir: &Path, name: Option<&str>) -> Result<Option<(String, Profile)>, String> {
    let table = read(dir);
    let name = match name {
        Some(name) => name.to_owned(),
        None => match table.get(CURRENT).and_then(Value::as_str) {
            Some(current) => current.to_owned(),
            None => return Ok(None),
        },
    };
    let Some(entry) = table.get(PROFILES).and_then(|profiles| profiles.get(&name)) else {
        return Ok(None);
    };
    let Some(url) = text(entry, "url") else {
        return Ok(None);
    };
    let device = match entry.as_table() {
        Some(entry) => device_of(&name, entry)?,
        None => None,
    };
    let token = text(entry, "token").unwrap_or_default();
    let token_command = text(entry, "token_command");
    let sources = usize::from(!token.is_empty())
        + usize::from(token_command.is_some())
        + usize::from(device.is_some());
    if sources > 1 {
        return Err(format!(
            "profile '{name}' has two token sources; run stair login again"
        ));
    }
    let profile = Profile {
        url,
        token,
        token_command,
        device,
        project: text(entry, "org").map(|id| Project {
            id,
            name: text(entry, "project_name"),
        }),
    };
    Ok(Some((name, profile)))
}

/// Saves `profile` under `name` and makes it the current one. It writes only the keys of its
/// one token source.
pub fn save(dir: &Path, name: &str, profile: &Profile) -> Result<(), String> {
    let mut entry = Table::new();
    entry.insert("url".into(), Value::String(profile.url.clone()));
    match &profile.device {
        Some(device) => put_device(&mut entry, device),
        None => {
            entry.insert("token".into(), Value::String(profile.token.clone()));
        }
    }
    if let Some(command) = &profile.token_command {
        entry.insert("token_command".into(), Value::String(command.clone()));
    }
    if let Some(project) = &profile.project {
        put_project(&mut entry, project);
    }
    update(dir, |table| {
        let profiles = table
            .entry(PROFILES)
            .or_insert_with(|| Value::Table(Table::new()));
        if let Some(profiles) = profiles.as_table_mut() {
            profiles.insert(name.to_owned(), Value::Table(entry));
        }
        table.insert(CURRENT.into(), Value::String(name.to_owned()));
        Ok(())
    })
}

/// Sets or clears the project of `name` and makes it current. Changes only the project keys under the
/// lock, so a refresh that landed after the caller's read keeps its rotated tokens (PD6).
pub fn set_project(dir: &Path, name: &str, project: Option<&Project>) -> Result<(), String> {
    update(dir, |table| {
        let entry = table
            .get_mut(PROFILES)
            .and_then(|profiles| profiles.get_mut(name))
            .and_then(Value::as_table_mut)
            .ok_or("no such profile")?;
        match project {
            Some(project) => put_project(entry, project),
            None => {
                entry.remove("org");
                entry.remove("project_name");
            }
        }
        table.insert(CURRENT.into(), Value::String(name.to_owned()));
        Ok(())
    })
}

fn put_project(entry: &mut Table, project: &Project) {
    entry.insert("org".into(), Value::String(project.id.clone()));
    match &project.name {
        Some(name) => entry.insert("project_name".into(), Value::String(name.clone())),
        None => entry.remove("project_name"),
    };
}

/// Removes `name`. When it was current, another profile (if any) becomes current.
pub fn remove(dir: &Path, name: &str) -> Result<bool, String> {
    update(dir, |table| {
        let Some(profiles) = table.get_mut(PROFILES).and_then(Value::as_table_mut) else {
            return Ok(false);
        };
        if profiles.remove(name).is_none() {
            return Ok(false);
        }
        let next = profiles.keys().next().cloned();
        match next {
            Some(next) => table.insert(CURRENT.into(), Value::String(next)),
            None => table.remove(CURRENT),
        };
        Ok(true)
    })
}

/// Checks a login with `GET /v1/orgs/{org}/whoami`: `Ok` when the server accepts the token.
pub fn check(url: &str, token: &str, org: &str, http: &dyn crate::Http) -> Result<(), String> {
    let env = crate::Env {
        url: url.to_owned(),
        token: token.to_owned(),
        by: "stair-cli".into(),
    };
    let request = crate::request(&env, crate::Method::GET, &[org, "whoami"], None, None)
        .map_err(|f| f.message)?;
    let reply = http.send(request)?;
    match reply.status {
        200 => Ok(()),
        401 | 403 => Err("the server rejected this token".into()),
        status => Err(crate::query::failure_text(status, &reply.body, org)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("stair-profile-{name}-{}", std::process::id()));
        fs::remove_dir_all(&dir).ok();
        dir
    }

    #[test]
    fn default_url_is_the_trimmed_saved_line() {
        let dir = temp("default-url");
        fs::create_dir_all(&dir).unwrap();
        assert_eq!(default_url(&dir), None);
        fs::write(dir.join("default_url"), "https://api.example.test\n").unwrap();
        assert_eq!(
            default_url(&dir).as_deref(),
            Some("https://api.example.test")
        );
        fs::write(dir.join("default_url"), "\n").unwrap();
        assert_eq!(default_url(&dir), None);
        fs::remove_dir_all(&dir).ok();
    }

    fn profile(url: &str) -> Profile {
        Profile {
            url: url.into(),
            token: "secret-token-value".into(),
            token_command: None,
            device: None,
            project: Some(Project {
                id: "acme".into(),
                name: None,
            }),
        }
    }

    #[cfg(unix)]
    #[test]
    fn save_narrows_an_existing_wide_profiles_file_and_makes_the_dir_private() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp("modes");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        fs::write(&path, "").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        save(&dir, "prod", &profile("https://a")).unwrap();
        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600);
        let fresh = temp("fresh").join("nested");
        save(&fresh, "prod", &profile("https://a")).unwrap();
        assert_eq!(mode(&fresh), 0o700);
    }

    #[test]
    fn save_makes_current_and_load_round_trips() {
        let dir = temp("roundtrip");
        save(&dir, "prod", &profile("https://a")).unwrap();
        save(&dir, "dev", &profile("https://b")).unwrap();
        let (name, loaded) = load(&dir, None).unwrap().unwrap();
        assert_eq!((name.as_str(), loaded.url.as_str()), ("dev", "https://b"));
        assert_eq!(loaded.project.map(|p| p.id).as_deref(), Some("acme"));
        assert_eq!(
            load(&dir, Some("prod")).unwrap().unwrap().1.url,
            "https://a"
        );
        assert!(load(&dir, Some("nope")).unwrap().is_none());
    }

    #[cfg(unix)]
    #[test]
    fn file_is_private() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp("mode");
        save(&dir, "p", &profile("https://a")).unwrap();
        let mode = fs::metadata(dir.join(FILE)).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn remove_moves_current() {
        let dir = temp("remove");
        save(&dir, "a", &profile("https://a")).unwrap();
        save(&dir, "b", &profile("https://b")).unwrap();
        assert!(remove(&dir, "b").unwrap());
        assert_eq!(load(&dir, None).unwrap().unwrap().0, "a");
        assert!(remove(&dir, "a").unwrap());
        assert!(load(&dir, None).unwrap().is_none());
        assert!(!remove(&dir, "a").unwrap());
    }

    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    /// Answers each refresh from a script and counts them.
    struct Refreshes {
        replies: Mutex<VecDeque<(u16, String)>>,
        count: AtomicUsize,
    }

    impl Issuer for Refreshes {
        fn post_form(&self, _: &str, _: &[(&str, &str)]) -> Result<(u16, String), String> {
            self.count.fetch_add(1, Ordering::SeqCst);
            Ok(self.replies.lock().unwrap().pop_front().expect("scripted"))
        }
    }

    fn refreshes(replies: &[(u16, &str)]) -> Refreshes {
        Refreshes {
            replies: Mutex::new(replies.iter().map(|(s, b)| (*s, (*b).to_owned())).collect()),
            count: AtomicUsize::new(0),
        }
    }

    const NOW: u64 = 10_000;

    fn device_profile(dir: &Path, expires_at: u64) -> Source {
        let device = DeviceLogin {
            device_url: "https://i/device".into(),
            token_url: "https://i/token".into(),
            client_id: "cid".into(),
            refresh_token: "r0".into(),
            access_token: "a0".into(),
            expires_at,
            email: None,
        };
        let login = Profile {
            device: Some(device),
            token: String::new(),
            ..profile("https://a")
        };
        save(dir, "p", &login).unwrap();
        Source::Device {
            dir: dir.to_owned(),
            name: "p".into(),
        }
    }

    fn saved_device(dir: &Path) -> DeviceLogin {
        load(dir, Some("p")).unwrap().unwrap().1.device.unwrap()
    }

    #[test]
    fn profile_a_token_with_more_than_a_minute_left_needs_no_refresh_and_no_lock() {
        let dir = temp("fresh-token");
        let source = device_profile(&dir, NOW + 61);
        let holder = private_file(&dir.join(LOCK), false).unwrap();
        holder.lock().unwrap();
        let issuer = refreshes(&[]);
        assert_eq!(source.token_at(&issuer, NOW), Ok(Some("a0".into())));
        assert_eq!(issuer.count.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn profile_a_token_with_a_minute_left_is_refreshed_and_rotated_in_one_write() {
        let dir = temp("stale-token");
        let source = device_profile(&dir, NOW + 60);
        let issuer = refreshes(&[(
            200,
            r#"{"access_token":"a1","refresh_token":"r1","expires_in":300}"#,
        )]);
        assert_eq!(source.token_at(&issuer, NOW), Ok(Some("a1".into())));
        let saved = saved_device(&dir);
        assert_eq!(
            (
                saved.access_token.as_str(),
                saved.refresh_token.as_str(),
                saved.expires_at
            ),
            ("a1", "r1", NOW + 300)
        );
        assert!(dir.join(LOCK).exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode =
                |name: &str| fs::metadata(dir.join(name)).unwrap().permissions().mode() & 0o777;
            assert_eq!((mode(FILE), mode(LOCK)), (0o600, 0o600));
        }
    }

    #[test]
    fn profile_two_callers_waiting_on_the_lock_refresh_once() {
        let dir = temp("two-callers");
        let source = device_profile(&dir, 0);
        let issuer = refreshes(&[(
            200,
            r#"{"access_token":"a1","refresh_token":"r1","expires_in":300}"#,
        )]);
        let holder = private_file(&dir.join(LOCK), false).unwrap();
        holder.lock().unwrap();
        std::thread::scope(|scope| {
            let callers: Vec<_> = (0..2)
                .map(|_| scope.spawn(|| source.token_at(&issuer, NOW)))
                .collect();
            std::thread::sleep(std::time::Duration::from_millis(200));
            drop(holder);
            for caller in callers {
                assert_eq!(caller.join().unwrap(), Ok(Some("a1".into())));
            }
        });
        assert_eq!(issuer.count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn profile_refresh_reads_the_expiry_from_expires_in_then_the_jwt_then_now() {
        let jwt = format!("h.{}.s", URL_SAFE_NO_PAD.encode(r#"{"exp":12345}"#));
        let cases = [
            (r#""expires_in":90"#.to_owned(), NOW + 90),
            (format!(r#""access_token":"{jwt}""#), 12_345),
            (String::new(), NOW),
        ];
        for (index, (extra, expected)) in cases.into_iter().enumerate() {
            let dir = temp(&format!("expiry-{index}"));
            let source = device_profile(&dir, 0);
            let access = if extra.contains("access_token") {
                String::new()
            } else {
                r#""access_token":"a1","#.to_owned()
            };
            let body = format!("{{{access}{extra}}}").replace(",}", "}");
            let issuer = refreshes(&[(200, &body)]);
            source.token_at(&issuer, NOW).unwrap();
            let saved = saved_device(&dir);
            assert_eq!(saved.expires_at, expected, "{body}");
            assert_eq!(
                saved.refresh_token, "r0",
                "no new refresh token keeps the old one"
            );
        }
    }

    #[test]
    fn profile_a_failed_refresh_says_to_log_in_again_and_changes_nothing() {
        let dir = temp("failed-refresh");
        let source = device_profile(&dir, 0);
        let before = fs::read(dir.join(FILE)).unwrap();
        let issuer = refreshes(&[(400, r#"{"error":"invalid_grant"}"#)]);
        assert_eq!(
            source.token_at(&issuer, NOW),
            Err("session expired: run stair login again".into())
        );
        assert_eq!(fs::read(dir.join(FILE)).unwrap(), before);
    }

    #[test]
    fn profile_load_refuses_two_sources_and_a_clear_text_device_url() {
        let dir = temp("refused");
        device_profile(&dir, 0);
        let path = dir.join(FILE);
        let text = fs::read_to_string(&path).unwrap();
        fs::write(
            &path,
            text.replace("[profiles.p]", "[profiles.p]\ntoken = \"t\""),
        )
        .unwrap();
        assert_eq!(
            load(&dir, Some("p")).err().as_deref(),
            Some("profile 'p' has two token sources; run stair login again")
        );
        fs::write(
            &path,
            text.replace("https://i/token", "http://issuer.example/token"),
        )
        .unwrap();
        assert!(load(&dir, Some("p")).is_err());
    }

    #[test]
    fn profile_set_org_keeps_a_refresh_that_landed_after_the_first_read() {
        let dir = temp("set-org-race");
        let source = device_profile(&dir, 0);
        let (name, stale) = load(&dir, Some("p")).unwrap().unwrap();
        assert_eq!(stale.device.unwrap().refresh_token, "r0");
        let issuer = refreshes(&[(
            200,
            r#"{"access_token":"a1","refresh_token":"r1","expires_in":300}"#,
        )]);
        source.token_at(&issuer, NOW).unwrap();
        let acme = Project {
            id: "acme".into(),
            name: None,
        };
        set_project(&dir, &name, Some(&acme)).unwrap();
        let (_, now) = load(&dir, Some("p")).unwrap().unwrap();
        let saved = now.device.unwrap();
        assert_eq!(
            (saved.access_token.as_str(), saved.refresh_token.as_str()),
            ("a1", "r1")
        );
        assert_eq!(now.project.map(|p| p.id).as_deref(), Some("acme"));
    }

    #[test]
    fn profile_save_of_a_device_source_writes_no_token_key() {
        let dir = temp("no-token-key");
        device_profile(&dir, 0);
        let text = fs::read_to_string(dir.join(FILE)).unwrap();
        assert!(
            !text.lines().any(|line| line.starts_with("token =")),
            "{text}"
        );
        assert!(text.contains("refresh_token"));
    }
}
