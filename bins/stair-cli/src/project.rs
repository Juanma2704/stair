// SPDX-License-Identifier: Apache-2.0
//! A project, as the console names it. The engine and the Table API call it an org (P17.2 D8).
//! An organization is the team above it; the CLI reads it from the sign-in to list projects.

use serde_json::Value;

use crate::{
    ACCESS_TOKEN_PREFIX, Env, Failure, Http, Method, device, profile, query, refused, request,
    rows, work,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Project {
    /// A plain name: it is a URL path segment and a working file's name.
    pub id: String,
    pub name: Option<String>,
}

impl Project {
    /// The name a person reads, safe for a terminal.
    pub fn label(&self) -> String {
        query::visible(self.name.as_deref().unwrap_or(&self.id))
    }
}

/// `GET /v1/whoami`, plus the sign-in's organization: what a person with no project can know.
pub(crate) fn identity(conn: &Env, http: &dyn Http) -> Result<Value, Failure> {
    let request = crate::request_at(conn, Method::GET, &["whoami"], None, None)?;
    let reply = crate::send(http, request)?;
    if reply.status != 200 {
        return Err(crate::server_refusal(reply.status, &reply.body, ""));
    }
    let mut body = crate::json(&reply.body)?;
    let organization = OrganizationId::of_token(&conn.token).map(|organization| organization.0);
    body["organization"] = organization.into();
    Ok(body)
}

/// [`identity`] as one line for a person.
pub(crate) fn signed_in(identity: &Value) -> String {
    let field = |key: &str| identity[key].as_str().map(query::visible);
    let mut line = format!(
        "signed in as {} · organization: {}",
        field("principal").unwrap_or_else(|| "(unknown)".to_owned()),
        field("organization").unwrap_or_else(|| "none on this sign-in".to_owned()),
    );
    if let Some(project) = field("token_project") {
        line.push_str(&format!(" · token limited to project {project}"));
    }
    line
}

/// The console's organization.
struct OrganizationId(String);

impl OrganizationId {
    /// The `org_id` claim, unverified: the server checks membership of every row it returns.
    fn of_token(token: &str) -> Option<Self> {
        device::claim(token, "org_id")?
            .as_str()
            .map(|id| Self(id.to_owned()))
    }
}

#[derive(Default)]
pub(crate) struct Listing {
    pub projects: Vec<Project>,
    /// Ids the server could not read just now.
    pub unavailable: Vec<String>,
}

pub(crate) enum Unlisted {
    /// The token may not ask this, or is not accepted: the server answers both alike.
    Refused(String),
    Failed(String),
}

impl Unlisted {
    pub(crate) fn reason(self) -> String {
        match self {
            Unlisted::Refused(reason) | Unlisted::Failed(reason) => reason,
        }
    }
}

const OWN: (&str, &str) = ("creator", "me");

/// The projects this token can name, sorted by label: those of the sign-in's organization and
/// those the person created. An admin token, with no organization, lists them all.
pub(crate) fn list(conn: &Env, http: &dyn Http) -> Result<Listing, Unlisted> {
    let mut listing = if conn.token.starts_with(ACCESS_TOKEN_PREFIX) {
        fetch(conn, http, Some(OWN))?
    } else if let Some(organization) = OrganizationId::of_token(&conn.token) {
        let mut listing = fetch(conn, http, Some(("organization", &organization.0)))?;
        // A token that may not ask for its own projects adds none.
        if let Ok(own) = fetch(conn, http, Some(OWN)) {
            listing.projects.extend(own.projects);
            listing.unavailable.extend(own.unavailable);
        }
        listing
    } else {
        match fetch(conn, http, None) {
            Err(Unlisted::Refused(reason)) => {
                fetch(conn, http, Some(OWN)).map_err(|_| Unlisted::Refused(reason))?
            }
            all => all?,
        }
    };
    listing
        .projects
        .sort_by_cached_key(|p| (p.label().to_lowercase(), p.id.clone()));
    listing.projects.dedup_by(|a, b| a.id == b.id);
    listing.unavailable.sort();
    listing.unavailable.dedup();
    Ok(listing)
}

fn fetch(conn: &Env, http: &dyn Http, filter: Option<(&str, &str)>) -> Result<Listing, Unlisted> {
    let failed = |failure: Failure| Unlisted::Failed(failure.message);
    let mut request = request(conn, Method::GET, &[], None, None).map_err(failed)?;
    if let Some((key, value)) = filter {
        request.url.query_pairs_mut().append_pair(key, value);
    }
    let reply = http.send(request).map_err(Unlisted::Failed)?;
    if reply.status != 200 {
        let reason = query::failure_text(reply.status, &reply.body, "");
        return Err(match reply.status {
            401 | 403 => Unlisted::Refused(reason),
            _ => Unlisted::Failed(reason),
        });
    }
    let body = crate::json(&reply.body).map_err(failed)?;
    let projects = rows(&body, "orgs")
        .iter()
        .filter_map(|row| {
            Some(Project {
                id: work::valid(row["org_id"].as_str()?).ok()?,
                name: row["name"]
                    .as_str()
                    .filter(|name| !name.is_empty())
                    .map(str::to_owned),
            })
        })
        .collect();
    let unavailable = rows(&body, "unavailable")
        .iter()
        .filter_map(Value::as_str)
        .map(query::visible)
        .collect();
    Ok(Listing {
        projects,
        unavailable,
    })
}

/// The projects `reference` means: the one with that id, else those with that name, else
/// those with that name in any case.
pub(crate) fn find<'a>(projects: &'a [Project], reference: &str) -> Vec<&'a Project> {
    let matching = |is_match: &dyn Fn(&Project) -> bool| -> Vec<&'a Project> {
        projects.iter().filter(|p| is_match(p)).collect()
    };
    let by_id = matching(&|p| p.id == reference);
    if !by_id.is_empty() {
        return by_id;
    }
    let exact = matching(&|p| p.name.as_deref() == Some(reference));
    if !exact.is_empty() {
        return exact;
    }
    let wanted = reference.to_lowercase();
    matching(&|p| {
        p.name
            .as_ref()
            .is_some_and(|name| name.to_lowercase() == wanted)
    })
}

/// The one project `reference` means. An id the list does not hold is taken when the server
/// answers for it, so an API key, which lists nothing, can still name its project.
pub(crate) fn pick(
    conn: &Env,
    http: &dyn Http,
    listing: &Listing,
    reference: &str,
) -> Result<Project, Failure> {
    match find(&listing.projects, reference).as_slice() {
        [one] => Ok((*one).clone()),
        [] => {
            let answers = work::valid(reference).is_ok()
                && profile::check(&conn.url, &conn.token, reference, http).is_ok();
            if answers {
                return Ok(Project {
                    id: reference.to_owned(),
                    name: None,
                });
            }
            Err(refused(format!(
                "no project `{}`: not in your list, and the server does not answer for that id. \
                 A name works only for a project in `stair project list`; otherwise use the id \
                 in the console URL /project/<id>. `stair whoami` shows who you are.",
                query::visible(reference)
            )))
        }
        several => {
            let ids: Vec<&str> = several.iter().map(|p| p.id.as_str()).collect();
            Err(refused(format!(
                "{} projects are named `{}`. Use an id: {}",
                ids.len(),
                query::visible(reference),
                ids.join(", ")
            )))
        }
    }
}

/// [`pick`] from a fresh list.
pub(crate) fn resolve(conn: &Env, http: &dyn Http, reference: &str) -> Result<Project, Failure> {
    match list(conn, http) {
        Ok(listing) => pick(conn, http, &listing, reference),
        Err(Unlisted::Refused(reason)) => {
            pick(conn, http, &Listing::default(), reference).map_err(|_| refused(reason))
        }
        Err(failed) => Err(refused(failed.reason())),
    }
}
