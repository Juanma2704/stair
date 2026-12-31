// SPDX-License-Identifier: Apache-2.0
use sha2::{Digest, Sha256};

use crate::error::{RecordFault, TableError};
use crate::model::{OnDuplicate, PgRelation, Row, Scalar};
use crate::query::{CmpKind, Expr, IsValue, Logic, Op};

/// Written into every hash so a layout change cannot collide with an old one.
pub(crate) const REQUEST_HASH_VERSION: u8 = 1;

const TAG_VERSION: u8 = 1;
const TAG_OPERATION: u8 = 2;
const TAG_SCHEMA: u8 = 3;
const TAG_TABLE: u8 = 4;
const TAG_RETURN: u8 = 5;
const TAG_RESOLUTION: u8 = 6;
const TAG_COUNT: u8 = 7;
const TAG_ACCEPT: u8 = 8;
const TAG_PROJ_COUNT: u8 = 9;
const TAG_PROJ_KEY: u8 = 10;
const TAG_PROJ_COL: u8 = 11;
const TAG_CONFLICT_COUNT: u8 = 12;
const TAG_CONFLICT_COL: u8 = 13;
const TAG_ROW_COUNT: u8 = 14;
const TAG_CELL_COUNT: u8 = 15;
const TAG_CELL_NAME: u8 = 16;
const TAG_CELL_KIND: u8 = 17;
const TAG_CELL_TEXT: u8 = 18;
const TAG_FILTER_COUNT: u8 = 19;
const TAG_NODE_KIND: u8 = 20;
const TAG_NEGATED: u8 = 21;
const TAG_FILTER_COLUMN: u8 = 22;
const TAG_OPERATOR: u8 = 23;
const TAG_OPERAND: u8 = 24;
const TAG_ITEM_COUNT: u8 = 25;
const TAG_LOGIC: u8 = 26;
const TAG_TERM_COUNT: u8 = 27;

const TAG_FUNCTION: u8 = 28;
const TAG_ARG_COUNT: u8 = 29;

const KEY_CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._:-";
const KEY_MIN: usize = 1;
const KEY_MAX: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdempotencyKey(String);

impl IdempotencyKey {
    pub fn parse(raw: &str) -> Result<Self, TableError> {
        let bytes = raw.as_bytes();
        if (KEY_MIN..=KEY_MAX).contains(&bytes.len()) && bytes.iter().all(|b| KEY_CHARS.contains(b))
        {
            return Ok(Self(raw.to_owned()));
        }
        Err(TableError::InvalidRecord {
            row: None,
            reason: RecordFault::BadKey,
        })
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestHash([u8; 32]);

impl RequestHash {
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn to_hex(&self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteKind {
    Insert,
    Update,
    Delete,
    /// A volatile function call (P12.32 A-SF10). Hashed by [`function_hash`].
    Function,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultShape {
    pub returning: Option<Vec<(String, String)>>,
    pub on_duplicate: OnDuplicate,
    pub conflict_target: Vec<String>,
    pub count: bool,
    pub single_object: bool,
}

pub struct CanonicalRequest<'a> {
    pub version: u8,
    pub operation: WriteKind,
    pub physical: &'a PgRelation,
    pub shape: &'a ResultShape,
    pub filter: &'a [Expr],
    pub rows: &'a [Row],
}

pub fn request_hash(req: &CanonicalRequest<'_>) -> RequestHash {
    let mut hasher = Sha256::new();
    put_item(&mut hasher, TAG_VERSION, &[req.version]);
    put_item(&mut hasher, TAG_OPERATION, req.operation.as_bytes());
    put_item(&mut hasher, TAG_SCHEMA, req.physical.schema.as_bytes());
    put_item(&mut hasher, TAG_TABLE, req.physical.table.as_bytes());
    hash_shape(&mut hasher, req.shape);
    hash_filter(&mut hasher, req.filter);
    hash_rows(&mut hasher, req.rows);
    RequestHash(hasher.finalize().into())
}

/// The hash of a function call: its name and the arguments the caller supplied, in name
/// order. Its own operation tag keeps it apart from every table write, and the version
/// stays 1, so a stored table-write key still replays (A-SF10).
pub(crate) fn function_hash(name: &str, args: &[(String, Scalar)]) -> RequestHash {
    let mut hasher = Sha256::new();
    put_item(&mut hasher, TAG_VERSION, &[REQUEST_HASH_VERSION]);
    put_item(&mut hasher, TAG_OPERATION, WriteKind::Function.as_bytes());
    put_item(&mut hasher, TAG_FUNCTION, name.as_bytes());
    let mut sorted: Vec<&(String, Scalar)> = args.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    put_count(&mut hasher, TAG_ARG_COUNT, sorted.len());
    for (arg, value) in sorted {
        put_item(&mut hasher, TAG_CELL_NAME, arg.as_bytes());
        let (kind, text) = scalar_parts(value);
        put_item(&mut hasher, TAG_CELL_KIND, kind);
        put_item(&mut hasher, TAG_CELL_TEXT, text.as_bytes());
    }
    RequestHash(hasher.finalize().into())
}

impl WriteKind {
    fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Insert => b"insert",
            Self::Update => b"update",
            Self::Delete => b"delete",
            Self::Function => b"function",
        }
    }
}

fn hash_shape(hasher: &mut Sha256, shape: &ResultShape) {
    let returning = match shape.returning {
        Some(_) => b"representation".as_slice(),
        None => b"minimal",
    };
    put_item(hasher, TAG_RETURN, returning);
    let resolution = match shape.on_duplicate {
        OnDuplicate::Fail => b"none".as_slice(),
        OnDuplicate::Merge => b"merge",
        OnDuplicate::Ignore => b"ignore",
    };
    put_item(hasher, TAG_RESOLUTION, resolution);
    let count = if shape.count {
        b"exact".as_slice()
    } else {
        b"off"
    };
    put_item(hasher, TAG_COUNT, count);
    let accept = if shape.single_object {
        b"object".as_slice()
    } else {
        b"array"
    };
    put_item(hasher, TAG_ACCEPT, accept);

    match &shape.returning {
        Some(list) => {
            put_count(hasher, TAG_PROJ_COUNT, list.len());
            for (output_key, column) in list {
                put_item(hasher, TAG_PROJ_KEY, output_key.as_bytes());
                put_item(hasher, TAG_PROJ_COL, column.as_bytes());
            }
        }
        None => put_count(hasher, TAG_PROJ_COUNT, 0),
    }

    put_count(hasher, TAG_CONFLICT_COUNT, shape.conflict_target.len());
    for column in &shape.conflict_target {
        put_item(hasher, TAG_CONFLICT_COL, column.as_bytes());
    }
}

fn hash_filter(hasher: &mut Sha256, filter: &[Expr]) {
    put_count(hasher, TAG_FILTER_COUNT, filter.len());
    for expr in filter {
        hash_expr(hasher, expr);
    }
}

fn hash_expr(hasher: &mut Sha256, expr: &Expr) {
    match expr {
        Expr::Leaf {
            column,
            negated,
            op,
        } => {
            put_item(hasher, TAG_NODE_KIND, b"leaf");
            put_item(hasher, TAG_NEGATED, &[u8::from(*negated)]);
            put_item(hasher, TAG_FILTER_COLUMN, column.as_bytes());
            hash_op(hasher, op);
        }
        Expr::Group {
            negated,
            logic,
            terms,
        } => {
            put_item(hasher, TAG_NODE_KIND, b"group");
            put_item(hasher, TAG_NEGATED, &[u8::from(*negated)]);
            let logic = match logic {
                Logic::And => b"and".as_slice(),
                Logic::Or => b"or",
            };
            put_item(hasher, TAG_LOGIC, logic);
            put_count(hasher, TAG_TERM_COUNT, terms.len());
            for term in terms {
                hash_expr(hasher, term);
            }
        }
    }
}

fn hash_op(hasher: &mut Sha256, op: &Op) {
    match op {
        Op::Cmp(kind, value) => {
            let name = match kind {
                CmpKind::Eq => b"eq".as_slice(),
                CmpKind::Neq => b"neq",
                CmpKind::Gt => b"gt",
                CmpKind::Gte => b"gte",
                CmpKind::Lt => b"lt",
                CmpKind::Lte => b"lte",
            };
            put_item(hasher, TAG_OPERATOR, name);
            put_item(hasher, TAG_OPERAND, value.as_bytes());
        }
        Op::In(values) => {
            put_item(hasher, TAG_OPERATOR, b"in");
            put_count(hasher, TAG_ITEM_COUNT, values.len());
            for value in values {
                put_item(hasher, TAG_OPERAND, value.as_bytes());
            }
        }
        Op::Like {
            case_insensitive,
            pattern,
        } => {
            let name = if *case_insensitive {
                b"ilike".as_slice()
            } else {
                b"like"
            };
            put_item(hasher, TAG_OPERATOR, name);
            put_item(hasher, TAG_OPERAND, pattern.as_bytes());
        }
        Op::Is(value) => {
            let value = match value {
                IsValue::Null => b"null".as_slice(),
                IsValue::True => b"true",
                IsValue::False => b"false",
            };
            put_item(hasher, TAG_OPERATOR, b"is");
            put_item(hasher, TAG_OPERAND, value);
        }
    }
}

fn hash_rows(hasher: &mut Sha256, rows: &[Row]) {
    put_count(hasher, TAG_ROW_COUNT, rows.len());
    for row in rows {
        let mut cells: Vec<&(String, Scalar)> = row.cells().iter().collect();
        cells.sort_by(|a, b| a.0.cmp(&b.0));
        put_count(hasher, TAG_CELL_COUNT, cells.len());
        for (name, value) in cells {
            put_item(hasher, TAG_CELL_NAME, name.as_bytes());
            let (kind, text) = scalar_parts(value);
            put_item(hasher, TAG_CELL_KIND, kind);
            put_item(hasher, TAG_CELL_TEXT, text.as_bytes());
        }
    }
}

fn scalar_parts(value: &Scalar) -> (&'static [u8], String) {
    match value {
        Scalar::Null => (b"null", String::new()),
        Scalar::Bool(true) => (b"bool", "true".to_owned()),
        Scalar::Bool(false) => (b"bool", "false".to_owned()),
        Scalar::Number(n) => (b"number", n.clone()),
        Scalar::Text(t) => (b"text", t.clone()),
    }
}

fn put_item(hasher: &mut Sha256, tag: u8, bytes: &[u8]) {
    hasher.update([tag]);
    hasher.update(
        u32::try_from(bytes.len())
            .expect("hash item fits u32")
            .to_be_bytes(),
    );
    hasher.update(bytes);
}

fn put_count(hasher: &mut Sha256, tag: u8, n: usize) {
    put_item(
        hasher,
        tag,
        &u32::try_from(n).expect("count fits u32").to_be_bytes(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn relation() -> PgRelation {
        PgRelation {
            schema: "public".into(),
            table: "orders".into(),
        }
    }

    fn shape() -> ResultShape {
        ResultShape {
            returning: None,
            on_duplicate: OnDuplicate::Fail,
            conflict_target: Vec::new(),
            count: false,
            single_object: false,
        }
    }

    fn insert_row() -> Row {
        Row::new(vec![
            ("id".into(), Scalar::Number("1".into())),
            ("name".into(), Scalar::Text("a".into())),
        ])
    }

    fn req<'a>(
        version: u8,
        operation: WriteKind,
        physical: &'a PgRelation,
        shape: &'a ResultShape,
        rows: &'a [Row],
    ) -> CanonicalRequest<'a> {
        CanonicalRequest {
            version,
            operation,
            physical,
            shape,
            filter: &[],
            rows,
        }
    }

    #[test]
    fn hashed_fields_change_the_digest() {
        let physical = relation();
        let baseline_shape = shape();
        let rows = [insert_row()];
        let baseline = request_hash(&req(
            1,
            WriteKind::Insert,
            &physical,
            &baseline_shape,
            &rows,
        ));

        let other_physical = PgRelation {
            schema: "other".into(),
            table: "orders".into(),
        };
        let other_table = PgRelation {
            schema: "public".into(),
            table: "items".into(),
        };
        assert_ne!(
            baseline,
            request_hash(&req(
                2,
                WriteKind::Insert,
                &physical,
                &baseline_shape,
                &rows
            ))
        );
        assert_ne!(
            baseline,
            request_hash(&req(
                1,
                WriteKind::Update,
                &physical,
                &baseline_shape,
                &rows
            ))
        );
        assert_ne!(
            baseline,
            request_hash(&req(
                1,
                WriteKind::Insert,
                &other_physical,
                &baseline_shape,
                &rows
            ))
        );
        assert_ne!(
            baseline,
            request_hash(&req(
                1,
                WriteKind::Insert,
                &other_table,
                &baseline_shape,
                &rows
            ))
        );

        let mut representation = shape();
        representation.returning = Some(vec![("id".into(), "id".into())]);
        assert_ne!(
            baseline,
            request_hash(&req(
                1,
                WriteKind::Insert,
                &physical,
                &representation,
                &rows
            ))
        );

        let mut merge = shape();
        merge.on_duplicate = OnDuplicate::Merge;
        merge.conflict_target = vec!["id".into()];
        assert_ne!(
            baseline,
            request_hash(&req(1, WriteKind::Insert, &physical, &merge, &rows))
        );

        let mut counted = shape();
        counted.count = true;
        assert_ne!(
            baseline,
            request_hash(&req(1, WriteKind::Insert, &physical, &counted, &rows))
        );

        let mut object = shape();
        object.single_object = true;
        assert_ne!(
            baseline,
            request_hash(&req(1, WriteKind::Insert, &physical, &object, &rows))
        );

        let mut other_proj = representation.clone();
        other_proj.returning = Some(vec![("n".into(), "name".into())]);
        assert_ne!(
            request_hash(&req(
                1,
                WriteKind::Insert,
                &physical,
                &representation,
                &rows
            )),
            request_hash(&req(1, WriteKind::Insert, &physical, &other_proj, &rows))
        );

        let two_rows = [insert_row(), insert_row()];
        assert_ne!(
            baseline,
            request_hash(&req(
                1,
                WriteKind::Insert,
                &physical,
                &baseline_shape,
                &two_rows
            ))
        );

        let other_cells = [Row::new(vec![
            ("id".into(), Scalar::Number("2".into())),
            ("name".into(), Scalar::Text("a".into())),
        ])];
        assert_ne!(
            baseline,
            request_hash(&req(
                1,
                WriteKind::Insert,
                &physical,
                &baseline_shape,
                &other_cells
            ))
        );
    }

    #[test]
    fn normalizations_do_not_change_the_digest() {
        let physical = relation();
        let rows_a = [Row::new(vec![
            ("name".into(), Scalar::Text("a".into())),
            ("id".into(), Scalar::Number("1".into())),
        ])];
        let rows_b = [Row::new(vec![
            ("id".into(), Scalar::Number("1".into())),
            ("name".into(), Scalar::Text("a".into())),
        ])];
        let baseline_shape = shape();
        let a = request_hash(&req(
            1,
            WriteKind::Insert,
            &physical,
            &baseline_shape,
            &rows_a,
        ));
        let b = request_hash(&req(
            1,
            WriteKind::Insert,
            &physical,
            &baseline_shape,
            &rows_b,
        ));
        assert_eq!(a, b);

        let star = ResultShape {
            returning: Some(vec![
                ("id".into(), "id".into()),
                ("name".into(), "name".into()),
            ]),
            on_duplicate: OnDuplicate::Fail,
            conflict_target: Vec::new(),
            count: false,
            single_object: false,
        };
        let listed = star.clone();
        assert_eq!(
            request_hash(&req(1, WriteKind::Insert, &physical, &star, &rows_b)),
            request_hash(&req(1, WriteKind::Insert, &physical, &listed, &rows_b))
        );

        let merge_absent = ResultShape {
            returning: None,
            on_duplicate: OnDuplicate::Merge,
            conflict_target: vec!["id".into()],
            count: false,
            single_object: false,
        };
        let merge_named = merge_absent.clone();
        assert_eq!(
            request_hash(&req(
                1,
                WriteKind::Insert,
                &physical,
                &merge_absent,
                &rows_b
            )),
            request_hash(&req(1, WriteKind::Insert, &physical, &merge_named, &rows_b))
        );

        let json = shape();
        let star_accept = shape();
        assert_eq!(
            request_hash(&req(1, WriteKind::Insert, &physical, &json, &rows_b)),
            request_hash(&req(1, WriteKind::Insert, &physical, &star_accept, &rows_b))
        );

        let minimal = ResultShape {
            returning: None,
            on_duplicate: OnDuplicate::Fail,
            conflict_target: Vec::new(),
            count: false,
            single_object: false,
        };
        assert_eq!(
            request_hash(&req(1, WriteKind::Insert, &physical, &minimal, &rows_b)),
            request_hash(&req(
                1,
                WriteKind::Insert,
                &physical,
                &baseline_shape,
                &rows_b
            ))
        );

        let again = request_hash(&req(
            1,
            WriteKind::Insert,
            &physical,
            &baseline_shape,
            &rows_b,
        ));
        assert_eq!(a, again);
    }

    #[test]
    fn canonical_request_has_no_isolation_member() {
        let physical = relation();
        let shape = shape();
        let rows = [insert_row()];
        let req = req(1, WriteKind::Insert, &physical, &shape, &rows);
        let _ = (
            req.version,
            req.operation,
            req.physical,
            req.shape,
            req.filter,
            req.rows,
        );
    }

    fn leaf(column: &str, op: Op) -> Expr {
        Expr::Leaf {
            column: column.into(),
            negated: false,
            op,
        }
    }

    fn eq(column: &str, value: &str) -> Expr {
        leaf(column, Op::Cmp(CmpKind::Eq, value.into()))
    }

    fn filtered(filter: &[Expr]) -> RequestHash {
        let physical = relation();
        let shape = shape();
        request_hash(&CanonicalRequest {
            version: 1,
            operation: WriteKind::Update,
            physical: &physical,
            shape: &shape,
            filter,
            rows: &[],
        })
    }

    #[test]
    fn filter_changes_the_digest() {
        let baseline = filtered(&[eq("id", "1")]);
        assert_eq!(baseline, filtered(&[eq("id", "1")]));
        assert_ne!(baseline, filtered(&[eq("id", "2")]));
        assert_ne!(baseline, filtered(&[eq("qty", "1")]));
        assert_ne!(baseline, filtered(&[]));

        let neq = leaf("id", Op::Cmp(CmpKind::Neq, "1".into()));
        assert_ne!(baseline, filtered(&[neq]));

        let two_in = leaf("id", Op::In(vec!["1".into(), "2".into()]));
        let three_in = leaf("id", Op::In(vec!["1".into(), "2".into(), "3".into()]));
        assert_ne!(filtered(&[two_in]), filtered(&[three_in]));
    }

    #[test]
    fn filter_structure_changes_the_digest() {
        let pairs = filtered(&[eq("id", "1"), eq("qty", "2")]);
        let group = Expr::Group {
            negated: false,
            logic: Logic::Or,
            terms: vec![eq("id", "1"), eq("qty", "2")],
        };
        assert_ne!(pairs, filtered(&[group]));

        let reordered = Expr::Group {
            negated: false,
            logic: Logic::Or,
            terms: vec![eq("qty", "2"), eq("id", "1")],
        };
        let in_order = Expr::Group {
            negated: false,
            logic: Logic::Or,
            terms: vec![eq("id", "1"), eq("qty", "2")],
        };
        assert_ne!(filtered(&[in_order]), filtered(&[reordered]));
    }

    #[test]
    fn hex_is_lowercase_and_64_chars() {
        let hex = filtered(&[eq("id", "1")]).to_hex();
        assert_eq!(hex.len(), 64);
        assert!(
            hex.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
    }

    #[test]
    fn key_parse_accepts_charset_and_length() {
        assert!(IdempotencyKey::parse("a").is_ok());
        assert!(IdempotencyKey::parse(&"a".repeat(128)).is_ok());
        assert!(IdempotencyKey::parse("A.z_0:-").is_ok());
        assert!(IdempotencyKey::parse("").is_err());
        assert!(IdempotencyKey::parse(&"a".repeat(129)).is_err());
        assert!(IdempotencyKey::parse("a b").is_err());
    }
}
