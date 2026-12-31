// SPDX-License-Identifier: Apache-2.0
//! Label grammar applied once at decode (P7.15 T1, NAMES-I2).

use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};

use crate::OrgError;

const PUBLIC_SCHEMA: &str = "public";
const RETIRED_SCHEMA: &str = "staging";
const RESERVED_SCHEMAS: &[&str] = &[
    "rw_catalog",
    "pg_catalog",
    "information_schema",
    "stair_files",
];
const TABLE_RESERVED_PREFIXES: &[&str] = &["pg_", "rw_", "__iceberg_"];
const TABLE_RESERVED_SUFFIXES: &[&str] = &["__sink_into", "_iceberg_sink", "_iceberg_src"];
const SERVING_SCHEMA_PREFIX: &str = "_stair";
const RESERVED_TABLE_LABELS: &[&str] = &["runs", "org", "files", "stair_run_log"];
const DEFAULT_DATASET: &str = "default";
const DATASET_MAX_BYTES: usize = 128;

/// Plain identifier after D12/D23 folding: `[a-z][a-z0-9_]*`, no dot.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct SchemaLabel(String);

/// The name a SQL `FROM` uses: a Table's or a Source's label.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct TableLabel(String);

/// Workflow label in the org's workflow namespace.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct WorkflowLabel(String);

/// Serving schema label; also refuses the `_stair` prefix (NAMES-P5.4).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct ServingSchemaLabel(String);

/// Serving table label.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct ServingTableLabel(String);

/// Org id: non-empty plain identifier, no dot (D12).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct OrgLabel(String);

/// A P13.6 D2 dataset name: 1 to 128 of `[A-Za-z0-9_-]`, compared exactly. Unrelated to `SchemaLabel`.
// Decode keeps the written text: `OrgDocument::validate_tables` refuses a bad one (V66).
#[derive(Clone, PartialEq, Eq, Debug, Deserialize, Serialize, JsonSchema)]
pub struct Dataset(String);

/// Why a label parse refused, with the part that was being parsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{part:?} {rule:?}")]
pub struct LabelRefusal {
    /// Which label kind was being parsed.
    pub part: LabelPart,
    /// Which grammar or reservation rule failed.
    pub rule: LabelRule,
}

/// Which label kind a [`LabelRefusal`] refers to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LabelPart {
    /// Org id.
    Org,
    /// Schema label.
    Schema,
    /// Table or source label.
    Table,
    /// Workflow label.
    Workflow,
    /// Serving schema label.
    ServingSchema,
    /// Serving table label.
    ServingTable,
}

/// Closed set of T1 label rules. No `Length` or `Case`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LabelRule {
    /// Empty after ASCII fold.
    Empty,
    /// Not `[a-z][a-z0-9_]*` after folding.
    NonPlainIdentifier,
    /// A part contained `.`.
    DottedPart,
    /// Three or more identifier parts.
    CatalogQualified,
    /// Schema label `staging`.
    RetiredSchema,
    /// A reserved spelling for this part.
    Reserved,
}

/// A relation-namespace reference, normalized at parse (D17).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct TableRef {
    schema: SchemaLabel,
    name: TableLabel,
}

impl SchemaLabel {
    /// Parse a schema label. Folds ASCII uppercase first (D12, D23).
    pub fn parse(written: &str) -> Result<Self, LabelRefusal> {
        parse_folded(written, LabelPart::Schema, |folded| {
            if folded == RETIRED_SCHEMA {
                Some(LabelRule::RetiredSchema)
            } else {
                RESERVED_SCHEMAS
                    .contains(&folded)
                    .then_some(LabelRule::Reserved)
            }
        })
        .map(Self)
    }

    /// D17: the built-in schema. Never absent, never retired.
    #[must_use]
    pub fn public() -> Self {
        Self(PUBLIC_SCHEMA.to_owned())
    }
}

impl TableLabel {
    /// Parse a table/source label. Folds ASCII uppercase first (D12, D23).
    pub fn parse(written: &str) -> Result<Self, LabelRefusal> {
        parse_folded(written, LabelPart::Table, |folded| {
            table_spelling_reserved(folded).then_some(LabelRule::Reserved)
        })
        .map(Self)
    }
}

impl WorkflowLabel {
    /// Parse a workflow label. Folds ASCII uppercase first (D12, D23).
    pub fn parse(written: &str) -> Result<Self, LabelRefusal> {
        parse_plain(written, LabelPart::Workflow).map(Self)
    }
}

impl ServingSchemaLabel {
    /// Parse a serving schema label. Folds ASCII uppercase first (D12, D23).
    pub fn parse(written: &str) -> Result<Self, LabelRefusal> {
        parse_folded(written, LabelPart::ServingSchema, |folded| {
            folded
                .starts_with(SERVING_SCHEMA_PREFIX)
                .then_some(LabelRule::Reserved)
        })
        .map(Self)
    }
}

impl ServingTableLabel {
    /// Parse a serving table label. Folds ASCII uppercase first (D12, D23).
    pub fn parse(written: &str) -> Result<Self, LabelRefusal> {
        parse_plain(written, LabelPart::ServingTable).map(Self)
    }
}

impl OrgLabel {
    /// Parse an org id. Folds ASCII uppercase first (D12, D23).
    pub fn parse(written: &str) -> Result<Self, LabelRefusal> {
        parse_plain(written, LabelPart::Org).map(Self)
    }
}

impl TableRef {
    /// From already-split identifier parts. One part: schema `public`. Three or more: `CatalogQualified`.
    pub fn from_parts(parts: &[&str]) -> Result<Self, LabelRefusal> {
        match parts {
            [] => Err(refuse(LabelPart::Table, LabelRule::Empty)),
            [name] => Ok(Self {
                schema: SchemaLabel::public(),
                name: TableLabel::parse(name)?,
            }),
            [schema, name] => Ok(Self {
                schema: SchemaLabel::parse(schema)?,
                name: TableLabel::parse(name)?,
            }),
            _ => Err(refuse(LabelPart::Table, LabelRule::CatalogQualified)),
        }
    }

    /// Schema of the reference.
    #[must_use]
    pub fn schema(&self) -> &SchemaLabel {
        &self.schema
    }

    /// Table/source label of the reference.
    #[must_use]
    pub fn name(&self) -> &TableLabel {
        &self.name
    }
}

impl Dataset {
    /// Parse a dataset name. Case is kept.
    ///
    /// # Errors
    ///
    /// [`OrgError::InvalidDatasetName`]: no table is known here.
    pub fn parse(text: &str) -> Result<Self, OrgError> {
        let in_alphabet = text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');
        if !in_alphabet || !(1..=DATASET_MAX_BYTES).contains(&text.len()) {
            return Err(OrgError::InvalidDatasetName {
                dataset: text.to_owned(),
            });
        }
        Ok(Self(text.to_owned()))
    }

    /// The dataset of a table that names none (D2).
    #[must_use]
    pub fn default_dataset() -> Self {
        Self(DEFAULT_DATASET.to_owned())
    }

    /// Borrow the name as written.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// `runs` and `org` cannot be declared. `parse` accepts both.
#[must_use]
pub fn is_reserved_table_label(label: &TableLabel) -> bool {
    RESERVED_TABLE_LABELS.contains(&label.as_str())
}

fn refuse(part: LabelPart, rule: LabelRule) -> LabelRefusal {
    LabelRefusal { part, rule }
}

fn grammar_before_reserved(folded: &str, part: LabelPart) -> Result<(), LabelRefusal> {
    if folded.is_empty() {
        return Err(refuse(part, LabelRule::Empty));
    }
    if folded.contains('.') {
        return Err(refuse(part, LabelRule::DottedPart));
    }
    Ok(())
}

fn is_plain_folded(folded: &str) -> bool {
    let mut chars = folded.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {
            chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        }
        _ => false,
    }
}

fn require_plain(folded: &str, part: LabelPart) -> Result<(), LabelRefusal> {
    if is_plain_folded(folded) {
        Ok(())
    } else {
        Err(refuse(part, LabelRule::NonPlainIdentifier))
    }
}

/// Fold, then grammar, then the part's reserved spellings, then plainness. One order for every label.
fn parse_folded(
    written: &str,
    part: LabelPart,
    reserved: impl FnOnce(&str) -> Option<LabelRule>,
) -> Result<String, LabelRefusal> {
    let folded = written.to_ascii_lowercase();
    grammar_before_reserved(&folded, part)?;
    if let Some(rule) = reserved(&folded) {
        return Err(refuse(part, rule));
    }
    require_plain(&folded, part)?;
    Ok(folded)
}

fn parse_plain(written: &str, part: LabelPart) -> Result<String, LabelRefusal> {
    parse_folded(written, part, |_| None)
}

fn table_spelling_reserved(folded: &str) -> bool {
    TABLE_RESERVED_PREFIXES
        .iter()
        .any(|prefix| folded.starts_with(prefix))
        || TABLE_RESERVED_SUFFIXES
            .iter()
            .any(|suffix| folded.ends_with(suffix))
}

macro_rules! impl_label_display_de {
    ($ty:ident) => {
        impl $ty {
            /// Borrow the folded spelling.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let written = String::deserialize(deserializer)?;
                Self::parse(&written).map_err(serde::de::Error::custom)
            }
        }
    };
}

impl_label_display_de!(SchemaLabel);
impl_label_display_de!(TableLabel);
impl_label_display_de!(WorkflowLabel);
impl_label_display_de!(ServingSchemaLabel);
impl_label_display_de!(ServingTableLabel);
impl_label_display_de!(OrgLabel);

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_fold<T>(parse: fn(&str) -> Result<T, LabelRefusal>, as_str: fn(&T) -> &str) {
        for written in ["Orders", "orders_2", "ORDERS"] {
            let got = parse(written).expect(written);
            assert_eq!(as_str(&got), written.to_ascii_lowercase(), "{written}");
        }
    }

    fn assert_grammar<T: std::fmt::Debug>(
        parse: fn(&str) -> Result<T, LabelRefusal>,
        part: LabelPart,
    ) {
        let cases = [
            ("my table", LabelRule::NonPlainIdentifier),
            ("9x", LabelRule::NonPlainIdentifier),
            ("a-b", LabelRule::NonPlainIdentifier),
            ("a.b", LabelRule::DottedPart),
            ("", LabelRule::Empty),
        ];
        for (written, rule) in cases {
            let err = parse(written).expect_err(written);
            assert_eq!(err.part, part, "{written}");
            assert_eq!(err.rule, rule, "{written}");
        }
    }

    #[test]
    fn tv1_fold_and_grammar_on_each_label_type() {
        assert_fold(SchemaLabel::parse, SchemaLabel::as_str);
        assert_fold(TableLabel::parse, TableLabel::as_str);
        assert_fold(WorkflowLabel::parse, WorkflowLabel::as_str);
        assert_fold(ServingSchemaLabel::parse, ServingSchemaLabel::as_str);
        assert_fold(ServingTableLabel::parse, ServingTableLabel::as_str);
        assert_fold(OrgLabel::parse, OrgLabel::as_str);

        assert_grammar(SchemaLabel::parse, LabelPart::Schema);
        assert_grammar(TableLabel::parse, LabelPart::Table);
        assert_grammar(WorkflowLabel::parse, LabelPart::Workflow);
        assert_grammar(ServingSchemaLabel::parse, LabelPart::ServingSchema);
        assert_grammar(ServingTableLabel::parse, LabelPart::ServingTable);
        assert_grammar(OrgLabel::parse, LabelPart::Org);

        let folded: SchemaLabel = serde_json::from_str("\"Orders\"").expect("fold via Deserialize");
        assert_eq!(folded.as_str(), "orders");
        assert!(serde_json::from_str::<TableLabel>("\"my table\"").is_err());
    }

    #[test]
    fn tv2_reserved_and_retired_spellings() {
        let staging = SchemaLabel::parse("staging").expect_err("staging");
        assert_eq!(staging.part, LabelPart::Schema);
        assert_eq!(staging.rule, LabelRule::RetiredSchema);

        for name in [
            "rw_catalog",
            "pg_catalog",
            "information_schema",
            "stair_files",
        ] {
            let err = SchemaLabel::parse(name).expect_err(name);
            assert_eq!(err.part, LabelPart::Schema);
            assert_eq!(err.rule, LabelRule::Reserved);
        }
        assert_eq!(SchemaLabel::parse("stagingx").unwrap().as_str(), "stagingx");

        for name in [
            "pg_x",
            "rw_x",
            "__iceberg_x",
            "t__sink_into",
            "t_iceberg_sink",
            "t_iceberg_src",
        ] {
            let err = TableLabel::parse(name).expect_err(name);
            assert_eq!(err.part, LabelPart::Table);
            assert_eq!(err.rule, LabelRule::Reserved);
        }
        for name in ["pgx", "t_sink_into", "iceberg_x"] {
            assert_eq!(TableLabel::parse(name).unwrap().as_str(), name);
        }

        let serving = ServingSchemaLabel::parse("_stair_x").expect_err("_stair_x");
        assert_eq!(serving.part, LabelPart::ServingSchema);
        assert_eq!(serving.rule, LabelRule::Reserved);
        assert_eq!(
            ServingSchemaLabel::parse("stair_x").unwrap().as_str(),
            "stair_x"
        );

        let runs = TableLabel::parse("runs").unwrap();
        let org = TableLabel::parse("org").unwrap();
        let orders = TableLabel::parse("orders").unwrap();
        assert!(is_reserved_table_label(&runs));
        assert!(is_reserved_table_label(&org));
        // Phase 15 D1: the file table's label, refused unconditionally.
        assert!(is_reserved_table_label(
            &TableLabel::parse("files").unwrap()
        ));
        assert!(!is_reserved_table_label(&orders));
    }

    #[test]
    fn tv3_table_ref_from_parts() {
        let bare = TableRef::from_parts(&["t"]).unwrap();
        let qualified = TableRef::from_parts(&["public", "t"]).unwrap();
        assert_eq!(bare, qualified);
        assert_eq!(bare.schema().as_str(), PUBLIC_SCHEMA);
        assert_eq!(bare.name().as_str(), "t");

        let sales = TableRef::from_parts(&["sales", "t"]).unwrap();
        assert_eq!(sales.schema().as_str(), "sales");
        assert_eq!(sales.name().as_str(), "t");

        let three = TableRef::from_parts(&["a", "b", "c"]).expect_err("three parts");
        assert_eq!(three.part, LabelPart::Table);
        assert_eq!(three.rule, LabelRule::CatalogQualified);

        let empty = TableRef::from_parts(&[""]).expect_err("empty part");
        assert_eq!(empty.part, LabelPart::Table);
        assert_eq!(empty.rule, LabelRule::Empty);
    }
}
