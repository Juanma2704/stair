// SPDX-License-Identifier: Apache-2.0
use stair_bridge::{KeyId, LakeTableRef, SessionBinding};
use stair_codec::{LakeLayout, WriteMode};
use stair_log::StreamId;

use crate::idem::IdempotencyKey;
use crate::query::{NonEmptyFilter, Query, SelectItem};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct OrgId(String);

impl OrgId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TableName(String);

impl TableName {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PhysicalTableId(String);

impl PhysicalTableId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ColumnName(String);

impl ColumnName {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnDecl {
    pub name: ColumnName,
    pub data_type: String,
    pub nullable: bool,
    /// Lake codec column id; unused by Operational tables.
    pub column_id: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SecretRef(String);

impl SecretRef {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct WriterId(String);

impl WriterId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PgRelation {
    pub schema: String,
    pub table: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableKind {
    Operational,
    Lake,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LakeProducer {
    KafkaTopic,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotRef {
    pub snapshot_id: String,
    pub sequence: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableShape {
    Operational {
        relation: PgRelation,
        /// The table has an Iceberg mirror a mixed statement can read (P12.38 D-CDC11).
        mirrored: bool,
        /// A pipeline syncs the table, so a write asks for its lock before it touches it
        /// (P12.48 ST6).
        synced: bool,
    },
    Lake {
        producer: LakeProducer,
        stream: StreamId,
        sink_writer: WriterId,
        layout: LakeLayout,
    },
    /// A materialized view: read-only, an Iceberg table read through the worker engine
    /// (P12.42 D-BI8).
    View { table: LakeTableRef },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedTable {
    pub org: OrgId,
    pub name: TableName,
    pub physical: PhysicalTableId,
    /// Table LR identity: a cache-binding key (program § 2.1, pass 8).
    pub table_id: [u8; 16],
    pub definition_version: u64,
    pub schema_revision: u64,
    pub columns: Vec<ColumnDecl>,
    pub key: Vec<ColumnName>,
    pub write_mode: WriteMode,
    pub barrier_open: bool,
    pub read_only: bool,
    pub shape: TableShape,
    pub catalog_revision: u64,
    pub org_db_secret_ref: SecretRef,
    pub kafka_secret_ref: Option<SecretRef>,
    /// File tables (Phase 15): readable, written only by the file service.
    pub engine_owned: bool,
}

impl TableShape {
    /// Whether a caller may write a table of this shape. A view is a refresh result:
    /// its only writer is the refresh (D13).
    pub fn accepts_writes(&self) -> bool {
        match self {
            Self::Operational { .. } | Self::Lake { .. } => true,
            Self::View { .. } => false,
        }
    }
}

pub(crate) const DECLARED_HINT_CAP: usize = 20;

impl ResolvedTable {
    pub fn kind(&self) -> TableKind {
        match self.shape {
            TableShape::Operational { .. } => TableKind::Operational,
            TableShape::Lake { .. } | TableShape::View { .. } => TableKind::Lake,
        }
    }

    /// The org-database relation of an Operational table.
    pub(crate) fn pg_relation(&self) -> Option<&PgRelation> {
        match &self.shape {
            TableShape::Operational { relation, .. } => Some(relation),
            TableShape::Lake { .. } | TableShape::View { .. } => None,
        }
    }

    /// The first declared column names, capped: the hint an unknown-column error carries.
    pub(crate) fn declared_hint(&self) -> Vec<String> {
        self.columns
            .iter()
            .take(DECLARED_HINT_CAP)
            .map(|decl| decl.name.as_str().to_owned())
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Scalar {
    Null,
    Bool(bool),
    Number(String),
    Text(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row(Vec<(String, Scalar)>);

impl Row {
    pub fn new(cells: Vec<(String, Scalar)>) -> Self {
        Self(cells)
    }

    pub fn cells(&self) -> &[(String, Scalar)] {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnDuplicate {
    Fail,
    Merge,
    Ignore,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOp {
    Insert {
        rows: Vec<Row>,
        on_duplicate: OnDuplicate,
        on_conflict: Option<Vec<String>>,
    },
    Update {
        filter: NonEmptyFilter,
        set: Row,
    },
    Delete {
        filter: NonEmptyFilter,
    },
}

/// Bound caller (`<type>:<id>`) and the hosted MCP server it may come through.
/// `org` is the `off` principal: `org:<org id>`, binds nothing. `user`, `service`, `admin` and
/// `delegated` are the verified callers of `enforce` (P13.5 D2, P13.6 D7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    pub principal: String,
    /// Set for a request from the hosted MCP server (P13.6 D7). Replaces `actor`.
    pub via: Option<Via>,
    /// The API key the caller's secret belongs to (P13.10 D5). Absent for a person, a deployment
    /// token, a source principal and a secret with no id.
    pub key: Option<KeyId>,
    pub superadmin: bool,
    /// The matched service token's role, which only the open implementation reads (PD21).
    pub token_role: Option<TokenRole>,
}

/// A service token's role (PD21).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenRole {
    Admin,
    Writer,
    Reader,
}

/// What a person's request came through (PD7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Via {
    /// A delegated token before the entry check: binds nothing, so the lease refuses it.
    Unchecked,
    /// After the entry check: binds as the person (D7).
    HostedMcp,
}

impl Principal {
    /// The `off` principal. Under `enforce` the kernel gate refuses it a lease.
    pub fn org(org: &OrgId) -> Self {
        Self {
            principal: format!("org:{}", org.as_str()),
            via: None,
            key: None,
            superadmin: false,
            token_role: None,
        }
    }

    /// `None` unless `sub` fits the D2 id rule.
    pub fn user(sub: &str, superadmin: bool) -> Option<Self> {
        Self::verified(format!("user:{sub}"), superadmin)
    }

    /// `None` unless `name` fits the D2 id rule. `admin` is the break-glass name ([`Self::admin`]).
    pub fn service(name: &str, superadmin: bool) -> Option<Self> {
        if name == "admin" {
            return None;
        }
        Self::verified(format!("service:{name}"), superadmin)
    }

    /// The operator's admin token (D14): `service:admin`. Not a superadmin: it opens org-config
    /// routes only, and the route layer says which (F4).
    pub fn admin() -> Self {
        Self {
            principal: "service:admin".to_owned(),
            via: None,
            key: None,
            superadmin: false,
            token_role: None,
        }
    }

    /// A person on a delegated token (D7), before the entry check: it binds nothing until the
    /// check passes. `superadmin` stays the person's.
    pub fn delegated(sub: &str, superadmin: bool) -> Option<Self> {
        Some(Self {
            via: Some(Via::Unchecked),
            ..Self::user(sub, superadmin)?
        })
    }

    /// The same person with no `via`: the entry check's binding (PD22).
    pub fn as_person(&self) -> Principal {
        Self {
            via: None,
            ..self.clone()
        }
    }

    /// The person after the entry check: binds as the person, through the hosted MCP server.
    pub fn hosted(self) -> Principal {
        Self {
            via: Some(Via::HostedMcp),
            ..self
        }
    }

    /// A deploy key's caller (P19.3 PD13): `deploy:<name>`, never a superadmin, no token role.
    /// `None` unless `name` fits the D1 id rule. It never binds an org session (D10).
    pub fn deploy(name: &str) -> Option<Self> {
        SessionBinding::new(&format!("service:{name}"), false, None)?;
        Some(Self {
            principal: format!("deploy:{name}"),
            via: None,
            key: None,
            superadmin: false,
            token_role: None,
        })
    }

    /// Whether this caller came on a deploy key.
    pub fn is_deploy(&self) -> bool {
        self.principal.starts_with("deploy:")
    }

    fn verified(principal: String, superadmin: bool) -> Option<Self> {
        SessionBinding::new(&principal, superadmin, None)?;
        Some(Self {
            principal,
            via: None,
            key: None,
            superadmin,
            token_role: None,
        })
    }
}

/// A member's role in one org (D4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrgRole {
    Admin,
    Member,
}

/// A right on one object (D3). `Creator`, on the org or a dataset only, is `Writer` plus
/// declaring new tables there (P16.3 A6, kernel version 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Right {
    Creator,
    Writer,
    Reader,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteRequest {
    pub org: OrgId,
    pub principal: Principal,
    pub table: TableName,
    pub op: WriteOp,
    pub returning: Option<Vec<SelectItem>>,
    pub count: bool,
    pub expect_one: bool,
    pub idempotency_key: Option<IdempotencyKey>,
    pub token: Option<String>,
    pub schema_revision: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadRequest {
    pub org: OrgId,
    pub principal: Principal,
    pub table: TableName,
    pub query: Query,
    pub count: bool,
    pub expect_one: bool,
    pub token: Option<String>,
    pub schema_revision: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadReply {
    pub body: String,
    pub offset: u64,
    pub rows: u64,
    /// A row existed beyond the page bound (D-CT70). Never set for `limit=0` or a Lake read.
    pub more: bool,
    pub total: Option<u64>,
    pub token: String,
    pub schema_revision: u64,
}

/// An undiscovered view `stair_acme.b_orders` keyed by `id`.
#[cfg(test)]
pub(crate) fn test_view_table() -> ResolvedTable {
    ResolvedTable {
        engine_owned: false,
        org: OrgId::new("acme"),
        name: TableName::new("orders"),
        physical: PhysicalTableId::new("batch"),
        table_id: [3; 16],
        definition_version: 1,
        schema_revision: 0,
        columns: vec![],
        key: vec![ColumnName::new("id")],
        write_mode: WriteMode::Upsert,
        barrier_open: false,
        read_only: false,
        shape: TableShape::View {
            table: LakeTableRef {
                namespace: "stair_acme".into(),
                table: "b_orders".into(),
            },
        },
        catalog_revision: 1,
        org_db_secret_ref: SecretRef::new("db"),
        kafka_secret_ref: None,
    }
}

#[cfg(test)]
pub(crate) fn test_layout() -> LakeLayout {
    use stair_codec::{LayoutSpec, Revision, TableId};
    LakeLayout::new(LayoutSpec {
        table: TableId([0; 16]),
        revision: Revision::new(1).expect("non-zero"),
        stream: Default::default(),
        columns: vec![],
        key: vec![],
        record_id_inputs: vec![],
    })
    .expect("empty append-only layout")
}

#[cfg(test)]
mod tests {
    use super::{
        OnDuplicate, OrgId, Principal, ReadRequest, TableName, Via, WriteOp, WriteRequest,
    };

    use crate::query::Query;

    #[test]
    fn stage1_principal_is_org_and_requests_carry_it() {
        let org = OrgId::new("acme");
        let principal = Principal::org(&org);
        assert_eq!(
            (principal.principal.as_str(), &principal.via),
            ("org:acme", &None)
        );
        assert_eq!(Principal::org(&OrgId::new("other")).principal, "org:other");

        let carried = Principal {
            principal: "org:other".into(),
            via: None,
            key: None,
            superadmin: false,
            token_role: None,
        };
        let mut write = WriteRequest {
            org: org.clone(),
            principal: principal.clone(),
            table: TableName::new("orders"),
            op: WriteOp::Insert {
                rows: Vec::new(),
                on_duplicate: OnDuplicate::Fail,
                on_conflict: None,
            },
            returning: None,
            count: false,
            expect_one: false,
            idempotency_key: None,
            token: None,
            schema_revision: None,
        };
        let read = ReadRequest {
            org,
            principal: principal.clone(),
            table: TableName::new("orders"),
            query: Query::empty(),
            count: false,
            expect_one: false,
            token: None,
            schema_revision: None,
        };
        assert_eq!(write.principal, principal);
        assert_eq!(read.principal, principal);
        write.principal = carried;
        assert_eq!(write.principal.principal, "org:other");
        assert_ne!(write.principal, Principal::org(&write.org));
    }

    /// V25: a delegated caller keeps the person's superadmin;
    /// no constructor sets a token role.
    #[test]
    fn principal_constructors_and_bindings() {
        let delegated = Principal::delegated("ana", true).expect("a person");
        assert_eq!(
            (
                delegated.principal.as_str(),
                &delegated.via,
                delegated.superadmin
            ),
            ("user:ana", &Some(Via::Unchecked), true)
        );
        assert!(Principal::delegated("a'b", false).is_none());

        let checked = delegated.clone().hosted();
        assert_eq!(checked.via, Some(Via::HostedMcp));
        assert_eq!(checked.principal, "user:ana");
        assert_eq!(checked.as_person().via, None);
        assert_eq!(
            delegated.as_person(),
            Principal::user("ana", true).expect("ana")
        );

        let every = [
            Principal::org(&OrgId::new("acme")),
            Principal::user("ana", false).expect("ana"),
            Principal::service("integrations", false).expect("integrations"),
            Principal::admin(),
            delegated,
        ];
        for caller in every {
            assert_eq!(caller.token_role, None, "{caller:?}");
        }
    }

    #[test]
    fn deploy_principal_names_the_key_and_never_binds() {
        let deploy = Principal::deploy("web").expect("deploy");
        assert_eq!(deploy.principal, "deploy:web");
        assert!(deploy.is_deploy());
        assert!(!deploy.superadmin);
        assert_eq!(deploy.token_role, None);
        assert!(stair_bridge::SessionBinding::new(&deploy.principal, false, None).is_none());
        assert!(Principal::deploy("has.dot").is_none());
        assert!(Principal::deploy("").is_none());
        assert!(
            !Principal::service("web", false)
                .expect("service")
                .is_deploy()
        );
    }
}
