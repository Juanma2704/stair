// SPDX-License-Identifier: Apache-2.0
//! Distinct identifier newtypes. These types are not interchangeable.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::spec::RwObjectKind;
use crate::ids::{ObjectName, OrgId, string_id};

string_id!(
    /// RisingWave database name (admin `dev`, or an org database).
    DbName
);

impl From<&OrgId> for DbName {
    fn from(org: &OrgId) -> Self {
        Self::new(org.as_str())
    }
}

/// RisingWave schema Stair provisions. `public` always exists; it is never created.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SchemaName {
    /// `staging` — leftover directory; live objects are `public` (P2.11 D13).
    Staging,
    /// `public` — stream workflow MVs and Kafka sinks. Present in every RW database.
    Public,
}

impl SchemaName {
    /// Catalog name as stored in RisingWave.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Staging => "staging",
            Self::Public => "public",
        }
    }

    /// Whether Stair issues `CREATE SCHEMA`. `public` always exists.
    pub const fn needs_create(self) -> bool {
        !matches!(self, Self::Public)
    }
}

impl fmt::Display for SchemaName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One RisingWave object: where it lives, what it is called, and what kind it is.
///
/// The triple every probe, `DROP`, and renderer in this crate already takes.
/// Equality includes the kind, so `public.orders`/`Table` and
/// `public.orders`/`View` are distinct values.
///
/// Deliberately has **no** `Display`, no `Serialize`, and no `qualified()`:
/// rendering stays in the renderers, which take [`Self::schema`] and
/// [`Self::name`] separately, quoting or not as their own SQL requires.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RwObject {
    schema: SchemaName,
    name: ObjectName,
    kind: RwObjectKind,
}

impl RwObject {
    /// Parse a schema, an unqualified object name, and a catalog kind.
    ///
    /// `None` for an empty or dotted name. `schema` and `kind` are closed enums,
    /// so neither can be empty or dotted.
    pub fn new(schema: SchemaName, name: ObjectName, kind: RwObjectKind) -> Option<Self> {
        if name.as_str().is_empty() || name.as_str().contains('.') {
            return None;
        }
        Some(Self { schema, name, kind })
    }

    /// Schema the object lives in.
    pub fn schema(&self) -> SchemaName {
        self.schema
    }

    /// Unqualified object name.
    pub fn name(&self) -> &ObjectName {
        &self.name
    }

    /// Catalog kind, for `rw_catalog` probes and `DROP`.
    pub fn kind(&self) -> RwObjectKind {
        self.kind
    }

    /// Same schema, same kind, a different name — a debris sibling.
    ///
    /// Re-parses, so `None` for an empty or dotted name.
    pub fn with_name(&self, name: ObjectName) -> Option<Self> {
        Self::new(self.schema, name, self.kind)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn org_id_is_not_topic_name() {
        fn takes_org(_: &OrgId) {}
        let org = OrgId::new("acme");
        takes_org(&org);
        assert_eq!(org.as_str(), "acme");
        assert_eq!(DbName::from(&org).as_str(), "acme");
    }

    fn table(name: &str) -> Option<RwObject> {
        RwObject::new(
            SchemaName::Staging,
            ObjectName::new(name),
            RwObjectKind::Table,
        )
    }

    #[test]
    fn rw_object_refuses_empty_and_dotted_names() {
        assert!(table("").is_none());
        assert!(table("a.b").is_none());
        assert!(table("orders").is_some());
    }

    #[test]
    fn rw_object_keeps_schema_name_and_kind() {
        let hot = table("orders").expect("plain name");
        assert_eq!(hot.schema(), SchemaName::Staging);
        assert_eq!(hot.name().as_str(), "orders");
        assert_eq!(hot.kind(), RwObjectKind::Table);

        let view = RwObject::new(
            SchemaName::Staging,
            ObjectName::new("orders"),
            RwObjectKind::View,
        )
        .expect("plain name");
        assert_ne!(hot, view);
    }

    #[test]
    fn with_name_carries_schema_and_kind_and_reparses() {
        let hot = RwObject::new(
            SchemaName::Public,
            ObjectName::new("orders"),
            RwObjectKind::Sink,
        )
        .expect("plain name");

        let next = hot
            .with_name(ObjectName::new("orders_next"))
            .expect("plain");
        assert_eq!(next.schema(), SchemaName::Public);
        assert_eq!(next.kind(), RwObjectKind::Sink);
        assert_eq!(next.name().as_str(), "orders_next");

        assert!(hot.with_name(ObjectName::new("a.b")).is_none());
    }

    /// `RwObject` is a value, not a renderer: it has no `Display`, no
    /// `Serialize`/`Deserialize`, and no `qualified()`. Callers spell
    /// `schema()` and `name()`, which is what the renderers take.
    #[test]
    fn rw_object_is_a_plain_value() {
        fn value<T: fmt::Debug + Clone + PartialEq + Eq + std::hash::Hash>() {}
        value::<RwObject>();
    }

    #[test]
    fn schema_names_are_stable_strings() {
        assert_eq!(SchemaName::Staging.as_str(), "staging");
        assert_eq!(SchemaName::Public.as_str(), "public");
        assert!(!SchemaName::Public.needs_create());
        assert!(SchemaName::Staging.needs_create());
    }
}
