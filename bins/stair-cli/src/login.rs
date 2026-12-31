// SPDX-License-Identifier: Apache-2.0
//! `stair login [project]` and `stair project use [project]`: sign in once, then name a project.
//! A saved session that still works is reused, so switching project opens no browser.

use std::fs;
use std::path::Path;
use std::time::Duration;

use crate::device::{self, Issuer};
use crate::profile::{self, Profile};
use crate::project::{self, Listing, Project, Unlisted};
use crate::{
    DEFAULT_BY, Env, Failure, Http, HttpRequest, Method, Url, query, refused, usage, use_target,
    work,
};

/// The person at the keyboard.
pub trait Person {
    /// False without a terminal: nothing is asked.
    fn interactive(&self) -> bool;
    fn ask(&self, prompt: &str) -> String;
    fn ask_secret(&self, prompt: &str) -> String;
    /// One of `items`, each a label and a hint; `initial` is highlighted. `None` when cancelled.
    fn select(
        &self,
        prompt: &str,
        items: &[(String, String)],
        initial: Option<usize>,
    ) -> Option<usize>;
    /// Progress and notes, on standard error.
    fn say(&self, line: &str);
    /// The answer of a command, on standard output.
    fn print(&self, line: &str);
    fn open_browser(&self, url: &str);
}

pub struct SignIn<'a> {
    pub env: &'a dyn Fn(&str) -> Option<String>,
    pub config_dir: &'a Path,
    /// The working directory, whose `.stair/org` wins over the saved project.
    pub folder: &'a Path,
    pub http: &'a dyn Http,
    pub issuer: &'a dyn Issuer,
    pub person: &'a dyn Person,
    /// `--json`: the answer is one JSON value, and so is a failure.
    pub json: bool,
}

/// The issuer endpoints and client id of a device login.
struct DeviceEndpoints {
    device_url: String,
    token_url: String,
    client_id: String,
}

#[derive(Default)]
struct Flags {
    url: Option<String>,
    project: Option<String>,
    token_stdin: bool,
    token_command: Option<String>,
    device: Option<DeviceEndpoints>,
}

const LOGIN_USAGE: &str = "usage: stair login [<project>] [--url u] [--token-stdin | \
     --token-command '<cmd>' | --device-url u --token-url u --client-id id]";

fn flags(words: &[String]) -> Result<Flags, Failure> {
    let mut flags = Flags::default();
    let (mut device_url, mut token_url, mut client_id) = (None, None, None);
    let mut words = words.iter();
    while let Some(word) = words.next() {
        let slot = match word.as_str() {
            "--token-stdin" => {
                flags.token_stdin = true;
                continue;
            }
            "--url" => &mut flags.url,
            "--project" | "--org" => &mut flags.project,
            "--token-command" => &mut flags.token_command,
            "--device-url" => &mut device_url,
            "--token-url" => &mut token_url,
            "--client-id" => &mut client_id,
            name if !name.starts_with('-') && flags.project.is_none() => {
                flags.project = Some(name.to_owned());
                continue;
            }
            _ => return Err(usage(LOGIN_USAGE)),
        };
        *slot = Some(words.next().ok_or_else(|| usage(LOGIN_USAGE))?.clone());
    }
    flags.device = match (device_url, token_url, client_id) {
        (None, ..) => None,
        (Some(device_url), Some(token_url), Some(client_id)) => Some(DeviceEndpoints {
            device_url,
            token_url,
            client_id,
        }),
        _ => return Err(usage("--device-url needs --token-url and --client-id")),
    };
    Ok(flags)
}

impl SignIn<'_> {
    /// `stair login …`, saved as `profile_name`. `words` follow the verb.
    pub fn login(&self, words: &[String], profile_name: &str) -> i32 {
        self.report(self.try_login(words, profile_name))
    }

    /// `stair project use [<project>]`: show or set the project of the saved login.
    pub fn use_project(&self, words: &[String], saved: Option<(String, Profile)>) -> i32 {
        self.report(self.try_use(words, saved))
    }

    fn report(&self, outcome: Result<(), Failure>) -> i32 {
        match outcome {
            Ok(()) => 0,
            Err(failure) => {
                if self.json {
                    self.person.say(&failure.json());
                } else {
                    self.person.say(&format!("✗ {}", failure.message));
                }
                failure.exit
            }
        }
    }

    fn try_login(&self, words: &[String], name: &str) -> Result<(), Failure> {
        let mut flags = flags(words)?;
        if self.person.interactive() {
            self.person.say("Attempting to log in...");
        }
        // A broken saved login is replaced, not reported.
        let saved = profile::load(self.config_dir, Some(name))
            .ok()
            .flatten()
            .map(|(_, saved)| saved);
        let url = self.server_url(flags.url.as_deref(), saved.as_ref())?;
        // A saved token only ever goes to the server it was saved for.
        let saved = saved.filter(|saved| saved.url == url);
        let current = saved.as_ref().and_then(|saved| saved.project.clone());
        let env_token = (self.env)("STAIR_TOKEN").is_some();
        // With a project named and a login saved, an exported token is no new sign-in.
        let switching = flags.project.is_some() && saved.as_ref().is_some_and(has_credential);
        let own_token =
            flags.token_stdin || flags.token_command.is_some() || (env_token && !switching);
        if flags.device.is_some() && own_token {
            return Err(usage(
                "--device-url cannot be mixed with --token-stdin, --token-command or STAIR_TOKEN",
            ));
        }

        if !own_token
            && flags.device.is_none()
            && let Some(saved) = &saved
            && let Some((conn, listing)) =
                self.live_session(name, saved, flags.project.as_deref())?
        {
            let held = self.still_held(&conn, &listing, current.clone());
            let dropped = current.is_some() && held.is_none();
            let wanted = flags.project.as_deref();
            let project = self.choose(&conn, &listing, wanted, held, dropped)?;
            profile::set_project(self.config_dir, name, project.as_ref()).map_err(refused)?;
            self.announce(name, email_of(saved), project.as_ref(), dropped);
            self.answer(name, project.as_ref());
            if env_token {
                self.person
                    .say("! $STAIR_TOKEN is set and wins over this login");
            }
            return Ok(());
        }

        let device = flags.device.take();
        let (mut login, token) = self.new_session(device, &flags, own_token, url)?;
        if saved.as_ref().is_some_and(has_credential) && !has_credential(&login) {
            return Err(refused("no token given: the saved login is kept"));
        }
        let conn = env_of(&login.url, token);
        let (listing, listed) = match project::list(&conn, self.http) {
            Ok(listing) => (listing, true),
            Err(Unlisted::Refused(_)) => (Listing::default(), false),
            Err(Unlisted::Failed(reason)) => {
                self.person
                    .say(&format!("! could not list projects: {reason}"));
                (Listing::default(), false)
            }
        };
        let held = self.still_held(&conn, &listing, current.clone());
        let dropped = current.is_some() && held.is_none();
        let wanted = flags.project.as_deref();
        let project = match self.choose(&conn, &listing, wanted, held.clone(), dropped) {
            Ok(project) => project,
            Err(failure) => {
                // The browser sign-in worked: keep it, so the retry does not repeat it.
                if login.device.is_some() {
                    login.project = held;
                    profile::save(self.config_dir, name, &login).map_err(refused)?;
                    self.person.say("! signed in; the project was not changed");
                }
                return Err(failure);
            }
        };
        match &project {
            Some(project) if !conn.token.is_empty() => {
                profile::check(&conn.url, &conn.token, &project.id, self.http)
                    .map_err(|reason| refused(format!("login failed: {reason}")))?;
            }
            // With no project, say whose token this is.
            None => match project::identity(&conn, self.http) {
                Ok(identity) => self
                    .person
                    .say(&format!("! {}", project::signed_in(&identity))),
                Err(_) if !listed => self
                    .person
                    .say("! token not checked: it needs a project (stair login <project>)"),
                Err(_) => {}
            },
            _ => {}
        }
        login.project = project;
        profile::save(self.config_dir, name, &login).map_err(refused)?;
        self.announce(name, email_of(&login), login.project.as_ref(), dropped);
        self.answer(name, login.project.as_ref());
        Ok(())
    }

    /// The `--json` answer of a sign-in or a project choice; the sentences stay on stderr.
    fn answer(&self, profile: &str, project: Option<&Project>) {
        if self.json {
            let project = project.map(|p| serde_json::json!({ "id": p.id, "name": p.name }));
            self.person
                .print(&serde_json::json!({ "profile": profile, "project": project }).to_string());
        }
    }

    /// The saved project while the server still holds it for this login, under its name now.
    fn still_held(
        &self,
        conn: &Env,
        listing: &Listing,
        current: Option<Project>,
    ) -> Option<Project> {
        let current = current?;
        if let Some(listed) = listing.projects.iter().find(|p| p.id == current.id) {
            return Some(listed.clone());
        }
        let held = conn.token.is_empty()
            || listing.unavailable.contains(&current.id)
            || profile::check(&conn.url, &conn.token, &current.id, self.http).is_ok();
        held.then_some(current)
    }

    fn server_url(&self, flag: Option<&str>, saved: Option<&Profile>) -> Result<String, Failure> {
        let url = flag
            .map(str::to_owned)
            .or_else(|| (self.env)("STAIR_URL"))
            .or_else(|| profile::default_url(self.config_dir))
            .or_else(|| saved.map(|saved| saved.url.clone()));
        let url = match url {
            Some(url) => url,
            None if self.person.interactive() => self.person.ask("Table API URL (https://…): "),
            None => return Err(usage("no server: pass --url <u>, or set STAIR_URL")),
        };
        let url = url.trim_end_matches('/');
        if url.is_empty() {
            return Err(usage("a URL is required"));
        }
        Ok(url.to_owned())
    }

    /// The saved login, when the server still takes it. `None` means sign in again.
    fn live_session(
        &self,
        name: &str,
        saved: &Profile,
        wanted: Option<&str>,
    ) -> Result<Option<(Env, Listing)>, Failure> {
        // No environment here: STAIR_TOKEN may belong to another server.
        let source = profile::source(&|_| None, Some((name, saved)), self.config_dir);
        let token = match source.token(self.issuer) {
            Ok(Some(token)) => token,
            // A token command that fails once is reported, not replaced.
            Err(reason) if saved.token_command.is_some() => return Err(refused(reason)),
            _ => return Ok(None),
        };
        let conn = env_of(&saved.url, token);
        match project::list(&conn, self.http) {
            Ok(listing) => Ok(Some((conn, listing))),
            Err(Unlisted::Refused(_)) => {
                let saved_id = saved.project.as_ref().map(|project| project.id.as_str());
                let still_works = [wanted, saved_id].into_iter().flatten().any(|id| {
                    work::valid(id).is_ok()
                        && profile::check(&conn.url, &conn.token, id, self.http).is_ok()
                });
                Ok(still_works.then(|| (conn, Listing::default())))
            }
            Err(failed) => Err(refused(failed.reason())),
        }
    }

    /// A new sign-in: the profile to save and the token to use now.
    fn new_session(
        &self,
        device: Option<DeviceEndpoints>,
        flags: &Flags,
        own_token: bool,
        url: String,
    ) -> Result<(Profile, String), Failure> {
        let endpoints = match device {
            Some(endpoints) => Some(endpoints),
            None if own_token => None,
            None => advertised(&url, self.http),
        };
        let mut login = Profile {
            url,
            token: String::new(),
            token_command: flags.token_command.clone(),
            device: None,
            project: None,
        };
        let token = if let Some(endpoints) = endpoints {
            let granted = device::login(
                self.issuer,
                &endpoints.device_url,
                &endpoints.token_url,
                &endpoints.client_id,
                &mut |line| {
                    self.person.say(line);
                    if let Some(url) = line.split_whitespace().find(|w| w.starts_with("https://")) {
                        self.person.open_browser(url);
                    }
                },
                &device::unix_now,
                &|seconds| std::thread::sleep(Duration::from_secs(seconds)),
            )
            .map_err(refused)?;
            let token = granted.access_token.clone();
            login.device = Some(granted);
            token
        } else if let Some(command) = &login.token_command {
            profile::run_command(command)
                .map_err(|reason| refused(format!("login failed: {reason}")))?
        } else {
            login.token = if flags.token_stdin {
                self.person.ask("")
            } else if let Some(token) = (self.env)("STAIR_TOKEN") {
                token
            } else if self.person.interactive() {
                self.person
                    .ask_secret("Admin token (hidden, empty if the server has auth off): ")
            } else {
                String::new()
            };
            login.token.clone()
        };
        Ok((login, token))
    }

    /// The project of this login: the one named, the only one, the person's answer, or the
    /// one already saved. Another one never replaces a saved one without being asked for.
    fn choose(
        &self,
        conn: &Env,
        listing: &Listing,
        wanted: Option<&str>,
        current: Option<Project>,
        dropped: bool,
    ) -> Result<Option<Project>, Failure> {
        if let Some(reference) = wanted {
            return project::pick(conn, self.http, listing, reference).map(Some);
        }
        if !listing.unavailable.is_empty() {
            self.person.say(&format!(
                "note: unavailable right now, so not listed: {}",
                listing.unavailable.join(", ")
            ));
        }
        let asks = self.person.interactive();
        match listing.projects.as_slice() {
            [only] if !asks && !dropped && current.as_ref().is_none_or(|c| c.id == only.id) => {
                Ok(Some(only.clone()))
            }
            [] if current.is_none() && asks => {
                let answer = self
                    .person
                    .ask("No projects listed. Project id (blank to skip): ");
                if answer.is_empty() {
                    return Ok(None);
                }
                project::pick(conn, self.http, listing, &answer).map(Some)
            }
            [] => Ok(current),
            projects if asks => self.ask_which(projects, current.as_ref()).map(Some),
            _ => Ok(current),
        }
    }

    /// The person's pick, starting on `current`.
    fn ask_which(
        &self,
        projects: &[Project],
        current: Option<&Project>,
    ) -> Result<Project, Failure> {
        let initial = current.and_then(|current| projects.iter().position(|p| p.id == current.id));
        let items: Vec<(String, String)> = projects
            .iter()
            .enumerate()
            .map(|(index, project)| {
                let mut hints = Vec::new();
                if project::find(projects, &project.label()).len() > 1 {
                    hints.push(format!("({})", project.id));
                }
                if initial == Some(index) {
                    hints.push("[current]".to_owned());
                }
                (project.label(), hints.join(" "))
            })
            .collect();
        self.person
            .select("Select the project to use", &items, initial)
            .and_then(|picked| projects.get(picked))
            .cloned()
            .ok_or_else(|| refused("no project chosen"))
    }

    fn try_use(&self, words: &[String], saved: Option<(String, Profile)>) -> Result<(), Failure> {
        let wanted = use_target(words).map_err(usage)?;
        let Some((name, login)) = saved else {
            return Err(refused("not logged in: run `stair login`"));
        };
        let Some(reference) = wanted else {
            if self.json {
                self.answer(&name, login.project.as_ref());
                return Ok(());
            }
            let Some(current) = &login.project else {
                self.person.print("(none)");
                return Ok(());
            };
            // The id alone on stdout, as scripts read it.
            self.person.print(&current.id);
            if current.name.is_some() {
                self.person.say(&current.label());
            }
            return Ok(());
        };
        let source = profile::source(&|_| None, Some((&name, &login)), self.config_dir);
        let token = source
            .token(self.issuer)
            .map_err(refused)?
            .unwrap_or_default();
        let conn = env_of(&login.url, token);
        let project = project::resolve(&conn, self.http, reference)?;
        if !conn.token.is_empty() {
            profile::check(&conn.url, &conn.token, &project.id, self.http).map_err(refused)?;
        }
        profile::set_project(self.config_dir, &name, Some(&project)).map_err(refused)?;
        self.announce(&name, email_of(&login), Some(&project), false);
        self.answer(&name, Some(&project));
        Ok(())
    }

    /// What was saved, and anything that overrides it where the person stands.
    fn announce(&self, name: &str, email: Option<&str>, project: Option<&Project>, dropped: bool) {
        let Some(project) = project else {
            let why = if dropped {
                "the saved one no longer answers: stair login <project>"
            } else {
                "create one in the console, then `stair login`"
            };
            self.person
                .say(&format!("✓ saved profile '{name}' with no project: {why}"));
            return;
        };
        self.person.say(&match email {
            Some(email) => format!(
                "✓ Logged in as {} with selected project {}",
                query::visible(email),
                project.label()
            ),
            None => format!("✓ saved profile '{name}' · project {}", project.label()),
        });
        let folder = fs::read_to_string(self.folder.join(".stair").join("org"))
            .ok()
            .map(|text| text.trim().to_owned());
        for (source, other) in [
            ("$STAIR_PROJECT", (self.env)("STAIR_PROJECT")),
            ("$STAIR_ORG", (self.env)("STAIR_ORG")),
            ("./.stair/org", folder),
        ] {
            if let Some(other) = other.filter(|other| !other.is_empty() && *other != project.id) {
                self.person.say(&format!(
                    "! {source} is '{}' and wins over this here",
                    query::visible(&other)
                ));
            }
        }
        self.person.say("  try: stair tables · stair sql");
    }
}

fn has_credential(login: &Profile) -> bool {
    !login.token.is_empty() || login.token_command.is_some() || login.device.is_some()
}

fn email_of(login: &Profile) -> Option<&str> {
    login.device.as_ref()?.email.as_deref()
}

fn env_of(url: &str, token: String) -> Env {
    Env {
        url: url.to_owned(),
        token,
        by: DEFAULT_BY.to_owned(),
    }
}

/// `GET /v1/login-config`; `None` when the server does not advertise a device login.
fn advertised(url: &str, http: &dyn Http) -> Option<DeviceEndpoints> {
    let request = HttpRequest {
        method: Method::GET,
        url: Url::parse(&format!("{url}/v1/login-config")).ok()?,
        bearer: String::new(),
        by: String::new(),
        precondition: None,
        body: None,
    };
    let reply = http
        .send(request)
        .ok()
        .filter(|reply| reply.status == 200)?;
    let body: serde_json::Value = serde_json::from_str(&reply.body).ok()?;
    let field = |name| body.get(name)?.as_str().map(str::to_owned);
    Some(DeviceEndpoints {
        device_url: field("device_url")?,
        token_url: field("token_url")?,
        client_id: field("client_id")?,
    })
}
