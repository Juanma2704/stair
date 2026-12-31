// SPDX-License-Identifier: Apache-2.0
//! The working directory. `.stair/org` names the current org; `.stair/<org>.json` is its
//! config and `.stair/<org>.json.revision` the revision it was pulled or applied at (D-OC9).

use std::fs;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::{Failure, refused, usage};

const DIR: &str = ".stair";
const ORG_FILE: &str = "org";
/// The chosen project; `STAIR_ORG` is its older name.
const ENV_PROJECT: [&str; 2] = ["STAIR_PROJECT", "STAIR_ORG"];
/// The longest org id the controller accepts (Databricks object-name cap).
const MAX_ORG_BYTES: usize = 255;

pub struct Workdir {
    root: PathBuf,
}

impl Workdir {
    pub fn new(dir: &Path) -> Self {
        Self {
            root: dir.join(DIR),
        }
    }

    /// The project of a verb: its argument, else the environment, else `.stair/org`.
    pub fn org(
        &self,
        arg: Option<&str>,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<String, Failure> {
        self.chosen(arg, env)?.ok_or_else(|| {
            usage(
                "no project: `stair whoami` shows who you are and `stair project list` yours; \
                 then `stair login <project>` or set STAIR_PROJECT",
            )
        })
    }

    /// As [`Workdir::org`], with `None` when nothing names a project.
    pub fn chosen(
        &self,
        arg: Option<&str>,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Option<String>, Failure> {
        if let Some(org) = arg {
            return valid(org).map(Some);
        }
        let from_env = |key: &&str| env(key).filter(|org| !org.is_empty());
        if let Some(org) = ENV_PROJECT.iter().find_map(from_env) {
            return valid(&org).map(Some);
        }
        match self.linked() {
            Some(org) => valid(&org).map(Some),
            None => Ok(None),
        }
    }

    /// The project this folder is linked to (`.stair/org`), not yet checked.
    pub fn linked(&self) -> Option<String> {
        let text = fs::read_to_string(self.root.join(ORG_FILE)).ok()?;
        Some(text.trim().to_owned()).filter(|org| !org.is_empty())
    }

    pub fn set_org(&self, tag: &str) -> Result<(), Failure> {
        self.write(&self.root.join(ORG_FILE), &format!("{tag}\n"))
    }

    pub fn file_exists(&self, org: &str) -> bool {
        self.file(org).exists()
    }

    /// The working file's text, or `None` when it does not exist.
    pub fn read(&self, org: &str) -> Result<Option<String>, Failure> {
        let path = self.file(org);
        match fs::read_to_string(&path) {
            Ok(text) => Ok(Some(text)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(refused(format!("{}: {error}", path.display()))),
        }
    }

    pub fn write_file(&self, org: &str, text: &str) -> Result<(), Failure> {
        self.write(&self.file(org), text)
    }

    /// The revision the working file was pulled or applied at.
    pub fn revision(&self, org: &str) -> Option<String> {
        fs::read_to_string(self.sidecar(org))
            .ok()
            .map(|text| text.trim().to_owned())
            .filter(|revision| !revision.is_empty())
    }

    /// Written after the document, so a crash never leaves a revision without its document.
    pub fn write_revision(&self, org: &str, revision: &str) -> Result<(), Failure> {
        self.write(&self.sidecar(org), &format!("{revision}\n"))
    }

    /// True when the file exists and its bytes are not the revision it was pulled at. A file
    /// with no revision (made by `add`) counts as edited.
    pub fn is_edited(&self, org: &str) -> Result<bool, Failure> {
        let Some(text) = self.read(org)? else {
            return Ok(false);
        };
        Ok(self.revision(org).as_deref() != Some(digest(&text).as_str()))
    }

    fn file(&self, org: &str) -> PathBuf {
        self.root.join(format!("{org}.json"))
    }

    fn sidecar(&self, org: &str) -> PathBuf {
        self.root.join(format!("{org}.json.revision"))
    }

    fn write(&self, path: &Path, text: &str) -> Result<(), Failure> {
        fs::create_dir_all(&self.root).map_err(|error| refused(format!("{error}")))?;
        fs::write(path, text).map_err(|error| refused(format!("{}: {error}", path.display())))
    }
}

/// `sha256:` and 64 lower-case hex digits over the bytes, the controller's token form.
pub fn digest(text: &str) -> String {
    format!("sha256:{:x}", Sha256::digest(text.as_bytes()))
}

/// An org id is one path segment of the working directory, so it is a plain name.
pub(crate) fn valid(org: &str) -> Result<String, Failure> {
    let plain = !org.is_empty()
        && org.len() <= MAX_ORG_BYTES
        && org
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_');
    if plain {
        Ok(org.to_owned())
    } else {
        Err(usage(format!(
            "project id `{org}` is not a plain name (letters, digits, - and _)"
        )))
    }
}
