// SPDX-License-Identifier: Apache-2.0
//! The authorization seam (P13.6 AM-8, PD19): every authorization question the data path and the
//! route layer ask, behind two traits. The open implementation sits in [`open`]; the kernel
//! implementation in `crates/stair-authz-kernel`. Under `off` neither is asked.

mod open;
mod timed;

pub use timed::{timed_authority, timed_gate};

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use stair_bridge::{KeyId, PgSession, SessionBinding};
use stair_codec::TableId;

use crate::error::{Refusal, TableError};
use crate::gate::Privilege;
use crate::model::{OrgId, OrgRole, Principal, ResolvedTable};
use crate::query::Page;

/// The feature [`Refusal::not_in_edition`] names for the source methods.
const SOURCES: &str = "sources";

/// A source id: `[a-z0-9]{8,32}` (architecture E3). Parse, never construct from unchecked text.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SourceId(String);

impl SourceId {
    /// `None` unless `text` is 8 to 32 lower-case ASCII letters and digits (PD8).
    pub fn parse(text: &str) -> Option<SourceId> {
        let fits = (8..=32).contains(&text.len())
            && text
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
        fits.then(|| SourceId(text.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What `make_source_writer` is asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewSourceWriter<'a> {
    pub id: &'a SourceId,
    pub dataset: &'a str,
    /// The ids the caller's apply just created.
    pub tables: &'a [TableId],
    pub unclaimed: Duration,
    /// Import only; the kernel admits it for admins alone.
    pub creator: Option<&'a Principal>,
}

/// The creator's standing as `source_standing` answers it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CreatorState {
    Active,
    Removed,
}

/// `source_standing`'s answer, bound as the source principal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceStanding {
    pub tables: Vec<TableId>,
    pub dataset: String,
    pub creator: String,
    pub creator_state: CreatorState,
    pub writer: bool,
}

/// One row of `list_source_writers`, column for column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceWriterRow {
    pub id: SourceId,
    pub principal: String,
    pub creator: String,
    /// The API key the creator made the source through, for a service creator that had one.
    pub creator_key: Option<KeyId>,
    pub dataset: String,
    pub tables: Vec<TableId>,
    /// Milliseconds since the epoch, by the kernel's clock.
    pub created_at: i64,
    pub claimed_at: Option<i64>,
    pub expired: bool,
}

/// One API key (P13.10 D2). `owner` is `user:<id>`, or none for a project key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApiKey {
    pub id: KeyId,
    pub name: String,
    pub owner: Option<String>,
    pub takes_unmarked: bool,
}

/// What `managed_key` answers about a key the caller manages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManagedKey {
    pub id: KeyId,
    pub owned: bool,
    /// The caller may mint a secret: the owner of an owned key, an admin on a project key.
    pub may_mint: bool,
    pub takes_unmarked: bool,
}

/// Why `create_key` made no key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CreateKeyError {
    NameTaken,
    LimitReached,
    Refused(Refusal),
}

/// The API keys of an org (P13.10 D2). Only the kernel edition has them.
#[async_trait]
pub trait KeyAuthority: Send + Sync + 'static {
    /// A user's key is theirs; an admin's is a project key, with no owner.
    async fn create_key(
        &self,
        org: &OrgId,
        caller: &Principal,
        name: &str,
    ) -> Result<ApiKey, CreateKeyError>;
    /// `NotFound` for no such key, `Unauthorized` for a key the caller does not manage.
    async fn managed_key(
        &self,
        org: &OrgId,
        caller: &Principal,
        name: &str,
    ) -> Result<ManagedKey, Refusal>;
    /// Undoes a create. By id, so it never removes a later key of the same name.
    async fn remove_key(&self, org: &OrgId, caller: &Principal, id: &KeyId) -> Result<(), Refusal>;
    /// Every key of the org: all pages of `list_keys`. For the admin's secret list.
    async fn keys(&self, org: &OrgId, caller: &Principal) -> Result<Vec<ApiKey>, Refusal>;
    /// The id of the project key (no owner) that `principal` names; `None` for any other name.
    async fn project_key(
        &self,
        org: &OrgId,
        caller: &Principal,
        principal: &str,
    ) -> Result<Option<KeyId>, Refusal>;
}

/// The data path's questions, asked inside the open transaction so a kernel answer sees the
/// principal that `BEGIN` bound.
#[async_trait]
pub trait Gate: Send + Sync + 'static {
    /// What the BEGIN batch binds. Open: Ok(None), always. Kernel: the five-setting binding,
    /// or Unavailable for a caller with none (an org: caller, an unchecked delegated caller).
    fn binding(&self, caller: &Principal) -> Result<Option<SessionBinding>, TableError>;
    /// Run once per new connection. Open: nothing. Kernel: version() must be exactly 3.
    async fn on_connect(&self, db: &mut PgSession) -> Result<(), TableError>;
    async fn table(
        &self,
        db: &mut PgSession,
        table: &ResolvedTable,
        caller: &Principal,
        asked: Privilege,
    ) -> Result<(), TableError>;
    async fn function(
        &self,
        db: &mut PgSession,
        org: &OrgId,
        name: &str,
        caller: &Principal,
    ) -> Result<(), TableError>;
    async fn readable(
        &self,
        db: &mut PgSession,
        caller: &Principal,
        ids: &[[u8; 16]],
    ) -> Result<BTreeSet<[u8; 16]>, TableError>;
    async fn callable(
        &self,
        db: &mut PgSession,
        caller: &Principal,
        names: &[String],
    ) -> Result<BTreeSet<String>, TableError>;
}

/// The route layer's questions about the org as a whole.
#[async_trait]
pub trait OrgAuthority: Send + Sync + 'static {
    /// None for a superadmin with no role; NotFound for a non-member (as org_role today).
    async fn role(&self, org: &OrgId, caller: &Principal) -> Result<Option<OrgRole>, Refusal>;
    /// The D4 document-read rule (OrgWriter class).
    async fn org_writer(&self, org: &OrgId, caller: &Principal) -> Result<bool, Refusal>;
    async fn whoami(&self, org: &OrgId, caller: &Principal) -> Result<serde_json::Value, Refusal>;
    /// Whether the caller may declare a new table in `dataset` (P16.3 A6). Open: an admin token
    /// role. Kernel: `creator` on the dataset or the org, capped as every right is. NotFound for
    /// a non-member. The default refuses, so an implementation that does not answer grants none.
    async fn can_create(
        &self,
        _org: &OrgId,
        _caller: &Principal,
        _dataset: &str,
    ) -> Result<bool, Refusal> {
        Ok(false)
    }

    /// Kernel: `make_source_writer` on the caller's binding. Default: not in this edition.
    async fn make_source_writer(
        &self,
        _org: &OrgId,
        _caller: &Principal,
        _w: &NewSourceWriter<'_>,
    ) -> Result<(), Refusal> {
        Err(Refusal::not_in_edition(SOURCES))
    }

    /// Kernel: `remove_source_writer`. Default: not in this edition.
    async fn remove_source_writer(
        &self,
        _org: &OrgId,
        _caller: &Principal,
        _id: &SourceId,
    ) -> Result<(), Refusal> {
        Err(Refusal::not_in_edition(SOURCES))
    }

    /// Kernel: `source_standing`, bound as the source principal. Default: not in this edition.
    async fn source_standing(
        &self,
        _org: &OrgId,
        _caller: &Principal,
        _id: &SourceId,
    ) -> Result<SourceStanding, Refusal> {
        Err(Refusal::not_in_edition(SOURCES))
    }

    /// Kernel: `sweep_source_writers`; the swept ids. Default: none.
    async fn sweep_source_writers(
        &self,
        _org: &OrgId,
        _caller: &Principal,
    ) -> Result<Vec<SourceId>, Refusal> {
        Ok(Vec::new())
    }

    /// Kernel: `list_source_writers`, org admins only. Default: not in this edition.
    async fn list_source_writers(
        &self,
        _org: &OrgId,
        _caller: &Principal,
        _page: Page,
    ) -> Result<Vec<SourceWriterRow>, Refusal> {
        Err(Refusal::not_in_edition(SOURCES))
    }
}

/// One implementation's gate and authority.
pub struct Authz {
    pub gate: Arc<dyn Gate>,
    pub authority: Arc<dyn OrgAuthority>,
}

impl Authz {
    /// A gate and an authority, each timed and counted (P13.9 ticket 4).
    pub fn new(gate: Arc<dyn Gate>, authority: Arc<dyn OrgAuthority>) -> Authz {
        Authz {
            gate: timed_gate(gate),
            authority: timed_authority(authority),
        }
    }

    /// The open implementation: rights from the caller's token role (PD21).
    pub fn open() -> Authz {
        Authz::new(Arc::new(open::OpenGate), Arc::new(open::OpenAuthority))
    }
}

/// A gate a transaction closure may capture. The closure captures this named type, never an
/// `Arc<dyn Gate>`: a captured trait object makes the caller's future fail `Send` inference (its
/// object lifetime is erased under the closure's higher-ranked session lifetime).
#[derive(Clone)]
pub(crate) struct HeldGate(pub(crate) Arc<dyn Gate>);

/// A gate answer that borrows only the session, so the closure future awaits no borrow of its
/// own captures.
pub(crate) type Asked<'db, T> = Pin<Box<dyn Future<Output = Result<T, TableError>> + Send + 'db>>;

impl HeldGate {
    pub(crate) fn table(
        self,
        db: &mut PgSession,
        table: ResolvedTable,
        caller: Principal,
        asked: Privilege,
    ) -> Asked<'_, ()> {
        Box::pin(async move { self.0.table(db, &table, &caller, asked).await })
    }

    pub(crate) fn readable(
        self,
        db: &mut PgSession,
        caller: Principal,
        ids: Vec<[u8; 16]>,
    ) -> Asked<'_, BTreeSet<[u8; 16]>> {
        Box::pin(async move { self.0.readable(db, &caller, &ids).await })
    }

    pub(crate) fn callable(
        self,
        db: &mut PgSession,
        caller: Principal,
        names: Vec<String>,
    ) -> Asked<'_, BTreeSet<String>> {
        Box::pin(async move { self.0.callable(db, &caller, &names).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_id_takes_only_8_to_32_lower_case_letters_and_digits() {
        for good in ["abcd1234", "a".repeat(32).as_str(), "01234567"] {
            assert_eq!(SourceId::parse(good).map(|id| id.0), Some(good.to_owned()));
        }
        for bad in [
            "abc1234",
            "a".repeat(33).as_str(),
            "ABCD1234",
            "abcd-1234",
            "abcd 1234",
            "abcdé234",
            "",
        ] {
            assert_eq!(SourceId::parse(bad), None, "{bad}");
        }
    }
}
