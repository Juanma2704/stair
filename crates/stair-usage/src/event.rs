// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;
use std::fmt;

use uuid::Uuid;

use crate::unit::Unit;

pub type Timestamp = chrono::DateTime<chrono::Utc>;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OrgId(String);

impl OrgId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableId(pub Uuid);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputLabel(pub String);

/// One process start of one producer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstanceId(Uuid);

impl InstanceId {
    /// A fresh id; call once per process.
    #[must_use]
    pub fn random() -> Self {
        Self(Uuid::new_v4())
    }

    #[must_use]
    pub fn as_uuid(self) -> Uuid {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProducerKind {
    TableApi,
    Worker,
    Controller,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Producer {
    pub kind: ProducerKind,
    pub instance: InstanceId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A gauge read at `time`.
    Absolute { time: Timestamp },
    /// A count over `[start, stop)`.
    Incremental { start: Timestamp, stop: Timestamp },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RequestClass {
    Read,
    Write,
    Statement,
    Function,
    File,
}

/// What a storage value is the size of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Subject {
    Database,
    Files,
    Table(TableId),
    Output(OutputLabel),
}

impl fmt::Display for Subject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database => f.write_str("database"),
            Self::Files => f.write_str("files"),
            Self::Table(table) => write!(f, "table:{}", table.0),
            Self::Output(label) => write!(f, "output:{}", label.0),
        }
    }
}

/// Never carries SQL text, row values, a principal or a token (UM-5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsageEvent {
    pub event_id: Uuid,
    pub org: OrgId,
    pub unit: Unit,
    pub kind: Kind,
    pub value: u64,
    /// Requests only; the counts sum to `value`.
    pub classes: Option<BTreeMap<RequestClass, u64>>,
    /// Storage only.
    pub subject: Option<Subject>,
    pub producer: Producer,
}
