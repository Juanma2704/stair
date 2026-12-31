// SPDX-License-Identifier: Apache-2.0
//! P13.13 DL-6: the Lake front's list beside a real Postgres.
//!
//! One table with the edge values of every type stands twice: in Postgres and in Iceberg. Each
//! query is the one that `postgres_fdw` sends for a query over a foreign table, taken from
//! `EXPLAIN VERBOSE`. Postgres runs that text; the front checks and writes it again, and the
//! worker's DataFusion session runs what the front wrote. The two answers must be equal.
//!
//! `SERVING_POSTGRES_URL` names a disposable Postgres 16 or 17 with `postgres_fdw`, as a
//! superuser: each test makes a database of its own and drops it. `P1313_SEED` repeats the
//! random queries of one run.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, TimeUnit};
use arrow::record_batch::RecordBatch;
use datafusion::catalog::{MemorySchemaProvider, SchemaProvider};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
use stair_batch::{AdHocSession, BatchRuntime, OrgSchemas, lake_table_provider};
use stair_table::{
    ColumnDecl, ColumnName, FrontForm, FrontRefusal, FrontType, LogicalType, front_comparable,
    front_query,
};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

use LogicalType::{
    BigInt, Boolean, Bytea, DoublePrecision as Double, Integer, Text, Timestamp, Timestamptz,
    Varchar,
};

const T: &[(&str, LogicalType)] = &[
    ("id", BigInt),
    ("i", Integer),
    ("i2", Integer),
    ("b", BigInt),
    ("b2", BigInt),
    ("d", Double),
    ("d2", Double),
    ("dm", Double),
    ("f", Boolean),
    ("f2", Boolean),
    ("s", Text),
    ("s2", Text),
    ("v", Varchar),
    ("v2", Varchar),
    ("ts", Timestamp),
    ("ts2", Timestamp),
    ("tz", Timestamptz),
    ("tz2", Timestamptz),
    ("bin", Bytea),
];
const U: &[(&str, LogicalType)] = &[("id", BigInt), ("i", Integer), ("s", Text), ("d", Double)];

/// The first column of each type, and the second.
const FIRST: &[(&str, LogicalType)] = &[
    ("i", Integer),
    ("b", BigInt),
    ("d", Double),
    ("f", Boolean),
    ("s", Text),
    ("v", Varchar),
    ("ts", Timestamp),
    ("tz", Timestamptz),
];
const SECOND: &[(&str, LogicalType)] = &[
    ("i2", Integer),
    ("b2", BigInt),
    ("d2", Double),
    ("f2", Boolean),
    ("s2", Text),
    ("v2", Varchar),
    ("ts2", Timestamp),
    ("tz2", Timestamptz),
];

const T_ROWS: usize = 90;
const U_ROWS: usize = 24;
/// The first and the last moment that the Lake stores (`TS_MIN_US`, `TS_MAX_US`).
const FIRST_MOMENT: i64 = -62_135_596_800_000_000;
const LAST_MOMENT: i64 = 253_402_300_799_999_999;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Cell {
    Null,
    Int(i128),
    /// The bits, with one `NaN` and one zero: what Postgres calls equal is equal here.
    Double(u64),
    Bool(bool),
    Text(String),
    Micros(i64),
    Bytes(Vec<u8>),
}

fn double(x: f64) -> Cell {
    let one = if x.is_nan() {
        f64::NAN
    } else if x == 0.0 {
        0.0
    } else {
        x
    };
    Cell::Double(one.to_bits())
}

/// The edge values of a type, as they are stored.
#[derive(Clone, Debug)]
enum Stored {
    Null,
    Int(i64),
    Double(f64),
    Bool(bool),
    Text(&'static str),
    Micros(i64),
    Bytes(&'static [u8]),
}

fn edges(ty: LogicalType) -> Vec<Stored> {
    use Stored::{Bool, Bytes, Double as D, Int, Micros, Null, Text as S};
    let ints = |values: &[i64]| values.iter().map(|&n| Int(n)).collect::<Vec<_>>();
    let mut edges = match ty {
        Integer => ints(&[0, 1, -1, 2, i32::MIN.into(), i32::MAX.into()]),
        BigInt => ints(&[
            0,
            1,
            -1,
            i64::MIN,
            i64::MAX,
            1 << 53,
            (1 << 53) + 1,
            i32::MAX as i64 + 1,
        ]),
        LogicalType::DoublePrecision => [
            0.0,
            -0.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MAX,
            -f64::MAX,
            f64::MIN_POSITIVE,
            5e-324,
            0.5,
            -0.5,
            2.5,
            1.0,
            0.1 + 0.2,
            9_007_199_254_740_992.0,
        ]
        .into_iter()
        .map(D)
        .collect(),
        Boolean => vec![Bool(true), Bool(false)],
        Text | Varchar => [
            "", "a", "A", "b", "ab", "abc", "a%b", "a_b", "a\\", "a\\b", "%", "_", "é", "İ", "Σ",
            "ß", "a\nb", "a.b", "(x)", "[x]", "^a$", "NULL", "{x}", "a,b", "q\"q", "o'o", " sp ",
            "\t", "😀", "\u{ffff}",
        ]
        .into_iter()
        .map(S)
        .collect(),
        Timestamp | Timestamptz => [
            FIRST_MOMENT,
            LAST_MOMENT,
            0,
            -1,
            1_577_836_800_500_000,
            1_798_000_000_123_456,
        ]
        .into_iter()
        .map(Micros)
        .collect(),
        Bytea => vec![Bytes(b""), Bytes(b"\0\x01"), Bytes(b"a\\b'")],
        LogicalType::Jsonb => unreachable!("the Lake has no jsonb"),
    };
    edges.push(Null);
    edges
}

/// `dm` holds values whose sums are exact, so that the order of the rows does not matter.
fn exact_doubles() -> Vec<Stored> {
    [0.0, -0.0, 0.5, -0.5, 1.5, 2.5, f64::NAN, 100.0]
        .into_iter()
        .map(Stored::Double)
        .chain([Stored::Null])
        .collect()
}

fn t_cell(row: usize, column: usize) -> Stored {
    let (name, ty) = T[column];
    if name == "id" {
        return Stored::Int(row as i64);
    }
    let values = if name == "dm" {
        exact_doubles()
    } else {
        edges(ty)
    };
    let n = values.len();
    // A second column meets the first in its own value and in others.
    let at = if name.ends_with('2') {
        row / n + row
    } else {
        row
    };
    values[at % n].clone()
}

fn u_cell(row: usize, column: usize) -> Stored {
    let (name, ty) = U[column];
    if name == "id" {
        return Stored::Int(row as i64);
    }
    let values = edges(ty);
    let n = values.len();
    values[(row * 3 + column) % n].clone()
}

/// The text of a stored value as Postgres reads it.
fn pg_text(value: &Stored, ty: LogicalType) -> Option<String> {
    Some(match value {
        Stored::Null => return None,
        Stored::Int(n) => n.to_string(),
        Stored::Double(x) if x.is_nan() => "NaN".to_owned(),
        Stored::Double(x) if x.is_infinite() => {
            format!("{}Infinity", if *x < 0.0 { "-" } else { "" })
        }
        Stored::Double(x) => format!("{x:?}"),
        Stored::Bool(b) => b.to_string(),
        Stored::Text(s) => (*s).to_owned(),
        Stored::Micros(us) => {
            let at = chrono::DateTime::from_timestamp_micros(*us).expect("a moment");
            let zone = if ty == Timestamptz { "+00" } else { "" };
            format!("{}{zone}", at.format("%Y-%m-%d %H:%M:%S%.6f"))
        }
        Stored::Bytes(bytes) => bytes.iter().fold("\\x".to_owned(), |mut text, byte| {
            text.push_str(&format!("{byte:02x}"));
            text
        }),
    })
}

fn quoted(text: Option<&str>) -> String {
    match text {
        Some(text) => format!("'{}'", text.replace('\'', "''")),
        None => "NULL".to_owned(),
    }
}

fn pg_type(ty: LogicalType) -> &'static str {
    match ty {
        Integer => "integer",
        BigInt => "bigint",
        LogicalType::DoublePrecision => "double precision",
        Boolean => "boolean",
        Text => "text",
        Varchar => "character varying",
        Timestamp => "timestamp without time zone",
        Timestamptz => "timestamp with time zone",
        Bytea => "bytea",
        LogicalType::Jsonb => "jsonb",
    }
}

fn declared(columns: &[(&str, LogicalType)]) -> Vec<ColumnDecl> {
    columns
        .iter()
        .enumerate()
        .map(|(i, (name, ty))| ColumnDecl {
            name: ColumnName::new(*name),
            data_type: match ty {
                Timestamp => "timestamp",
                Timestamptz => "timestamptz",
                Varchar => "varchar",
                other => pg_type(*other),
            }
            .to_owned(),
            nullable: true,
            column_id: i as u32 + 1,
        })
        .collect()
}

fn tables(label: &str) -> Option<Vec<ColumnDecl>> {
    match label {
        "t" => Some(declared(T)),
        "u" => Some(declared(U)),
        _ => None,
    }
}

// ---- Iceberg ----

fn arrow_column(values: &[Stored], ty: LogicalType, to: &DataType) -> ArrayRef {
    macro_rules! collect {
        ($variant:ident) => {
            values
                .iter()
                .enumerate()
                .map(|(_, value)| match value {
                    Stored::$variant(x) => Some(x.clone()),
                    Stored::Null => None,
                    other => panic!("{other:?} in a column of {ty:?}"),
                })
                .collect::<Vec<_>>()
        };
    }
    let array: ArrayRef = match ty {
        Integer => Arc::new(Int32Array::from(
            collect!(Int)
                .into_iter()
                .map(|n| n.map(|n| n as i32))
                .collect::<Vec<_>>(),
        )),
        BigInt => Arc::new(Int64Array::from(collect!(Int))),
        LogicalType::DoublePrecision => Arc::new(Float64Array::from(
            collect!(Double)
                .into_iter()
                .enumerate()
                // A batch pipeline can write a `NaN` with the sign bit set: every other one.
                .map(|(row, x)| {
                    x.map(|x| {
                        if x.is_nan() && row % 2 == 1 {
                            f64::from_bits(0xFFF8_0000_0000_0000)
                        } else {
                            x
                        }
                    })
                })
                .collect::<Vec<_>>(),
        )),
        Boolean => Arc::new(BooleanArray::from(collect!(Bool))),
        Text | Varchar => Arc::new(StringArray::from(collect!(Text))),
        Timestamp => Arc::new(TimestampMicrosecondArray::from(collect!(Micros))),
        Timestamptz => {
            Arc::new(TimestampMicrosecondArray::from(collect!(Micros)).with_timezone("+00:00"))
        }
        Bytea => Arc::new(BinaryArray::from_iter(collect!(Bytes))),
        LogicalType::Jsonb => unreachable!(),
    };
    cast(&array, to).expect("cast to the stored type")
}

/// The table in three data files, so that a filter has files to skip.
async fn iceberg_table(
    dir: &std::path::Path,
    name: &str,
    columns: &[(&str, LogicalType)],
    rows: usize,
    cell: fn(usize, usize) -> Stored,
) -> Table {
    let fields = columns
        .iter()
        .enumerate()
        .map(|(i, (_, ty))| {
            let primitive = match ty {
                Integer => PrimitiveType::Int,
                BigInt => PrimitiveType::Long,
                LogicalType::DoublePrecision => PrimitiveType::Double,
                Boolean => PrimitiveType::Boolean,
                Text | Varchar => PrimitiveType::String,
                Timestamp => PrimitiveType::Timestamp,
                Timestamptz => PrimitiveType::Timestamptz,
                Bytea => PrimitiveType::Binary,
                LogicalType::Jsonb => unreachable!(),
            };
            let id = i as i32 + 1;
            NestedField::optional(id, format!("c{id}"), Type::Primitive(primitive)).into()
        })
        .collect::<Vec<_>>();
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                format!("file://{}", dir.join(name).display()),
            )]),
        )
        .await
        .expect("catalog");
    let namespace = NamespaceIdent::new("ns".to_owned());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let schema = Schema::builder()
        .with_fields(fields)
        .build()
        .expect("schema");
    let creation = TableCreation::builder()
        .name(name.to_owned())
        .schema(schema)
        .build();
    let table = catalog
        .create_table(&namespace, creation)
        .await
        .expect("create");
    let metadata = table.metadata();
    let schema = metadata.current_schema().clone();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).expect("arrow"));
    let mut files = Vec::new();
    for (part, chunk) in (0..rows).collect::<Vec<_>>().chunks(rows / 3).enumerate() {
        let parquet = ParquetWriterBuilder::from_table_properties(
            &iceberg::spec::TableProperties::try_from(metadata.properties()).expect("props"),
            schema.clone(),
        )
        .expect("parquet");
        let rolling = RollingFileWriterBuilder::new(
            parquet,
            128 * 1024 * 1024,
            table.file_io().clone(),
            DefaultLocationGenerator::new(metadata).expect("locations"),
            DefaultFileNameGenerator::new(format!("part{part}"), None, DataFileFormat::Parquet),
        );
        let mut writer = DataFileWriterBuilder::new(rolling)
            .build(None)
            .await
            .expect("writer");
        let arrays = columns
            .iter()
            .enumerate()
            .map(|(i, (_, ty))| {
                let values: Vec<Stored> = chunk.iter().map(|&row| cell(row, i)).collect();
                arrow_column(&values, *ty, arrow.field(i).data_type())
            })
            .collect();
        writer
            .write(RecordBatch::try_new(Arc::clone(&arrow), arrays).expect("batch"))
            .await
            .expect("write");
        files.extend(writer.close().await.expect("close"));
    }
    let tx = Transaction::new(&table);
    let tx = tx
        .fast_append()
        .add_data_files(files)
        .apply(tx)
        .expect("append");
    tx.commit(&catalog).await.expect("commit")
}

// ---- Postgres ----

async fn connect(config: &tokio_postgres::Config) -> Client {
    let (client, connection) = config.connect(NoTls).await.expect("connect");
    tokio::spawn(connection);
    client
}

/// The rows of one simple query, as Postgres text.
async fn text_rows(client: &Client, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
    let messages = client.simple_query(sql).await.map_err(|err| {
        err.as_db_error()
            .map_or_else(|| err.to_string(), |db| db.message().to_owned())
    })?;
    Ok(messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).map(str::to_owned))
                    .collect(),
            ),
            _ => None,
        })
        .collect())
}

async fn must(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    text_rows(client, sql)
        .await
        .unwrap_or_else(|err| panic!("{err}\n{sql}"))
}

fn parsed(text: Option<&str>, ty: FrontType) -> Cell {
    let Some(text) = text else { return Cell::Null };
    match ty {
        FrontType::Numeric | FrontType::Column(Integer | BigInt) => {
            Cell::Int(text.parse().expect("an integer"))
        }
        FrontType::Column(LogicalType::DoublePrecision) => double(text.parse().expect("a double")),
        FrontType::Column(Boolean) => Cell::Bool(text == "t"),
        FrontType::Column(Text | Varchar) => Cell::Text(text.to_owned()),
        FrontType::Column(of @ (Timestamp | Timestamptz)) => {
            let wall = text.strip_suffix("+00").unwrap_or(text);
            assert_eq!(wall.len() < text.len(), of == Timestamptz, "{text}");
            let at = chrono::NaiveDateTime::parse_from_str(wall, "%Y-%m-%d %H:%M:%S%.f")
                .expect("a time");
            Cell::Micros(at.and_utc().timestamp_micros())
        }
        FrontType::Column(Bytea) => Cell::Bytes(
            text.as_bytes()[2..]
                .chunks(2)
                .map(|pair| {
                    u8::from_str_radix(std::str::from_utf8(pair).expect("hex"), 16).expect("hex")
                })
                .collect(),
        ),
        FrontType::Column(LogicalType::Jsonb) => unreachable!(),
    }
}

/// One column of the answer of DataFusion, which must have the type that the front named.
fn arrow_cells(array: &ArrayRef, ty: FrontType) -> Vec<Cell> {
    let of = |data_type: &DataType| cast(array, data_type).expect("cast");
    macro_rules! read {
        ($array:expr, $as:ty, $cell:expr) => {{
            let array = $array;
            let array = array.as_any().downcast_ref::<$as>().expect("array");
            (0..array.len())
                .map(|i| {
                    if array.is_null(i) {
                        Cell::Null
                    } else {
                        $cell(array.value(i))
                    }
                })
                .collect()
        }};
    }
    let kind = array.data_type();
    let fits = match ty {
        FrontType::Numeric => matches!(kind, DataType::Decimal128(_, 0)),
        FrontType::Column(Integer) => *kind == DataType::Int32,
        FrontType::Column(BigInt) => *kind == DataType::Int64,
        FrontType::Column(LogicalType::DoublePrecision) => *kind == DataType::Float64,
        FrontType::Column(Boolean) => *kind == DataType::Boolean,
        FrontType::Column(Text | Varchar) => matches!(
            kind,
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
        ),
        FrontType::Column(Timestamp) => *kind == DataType::Timestamp(TimeUnit::Microsecond, None),
        FrontType::Column(Timestamptz) => {
            matches!(kind, DataType::Timestamp(TimeUnit::Microsecond, Some(_)))
        }
        FrontType::Column(Bytea) => matches!(
            kind,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        ),
        FrontType::Column(LogicalType::Jsonb) => false,
    };
    assert!(fits, "the front named {ty:?} and DataFusion answers {kind}");
    match ty {
        FrontType::Numeric => read!(Arc::clone(array), arrow::array::Decimal128Array, Cell::Int),
        FrontType::Column(Integer) => {
            read!(Arc::clone(array), Int32Array, |n: i32| Cell::Int(n.into()))
        }
        FrontType::Column(BigInt) => {
            read!(Arc::clone(array), Int64Array, |n: i64| Cell::Int(n.into()))
        }
        FrontType::Column(LogicalType::DoublePrecision) => {
            read!(Arc::clone(array), Float64Array, double)
        }
        FrontType::Column(Boolean) => read!(Arc::clone(array), BooleanArray, Cell::Bool),
        FrontType::Column(Text | Varchar) => {
            read!(of(&DataType::Utf8), StringArray, |s: &str| Cell::Text(
                s.to_owned()
            ))
        }
        FrontType::Column(Timestamp | Timestamptz) => {
            read!(Arc::clone(array), TimestampMicrosecondArray, Cell::Micros)
        }
        FrontType::Column(Bytea) => {
            read!(of(&DataType::Binary), BinaryArray, |b: &[u8]| Cell::Bytes(
                b.to_vec()
            ))
        }
        FrontType::Column(LogicalType::Jsonb) => unreachable!(),
    }
}

struct Lake {
    admin: Client,
    database: String,
    /// The app's side: a session over the foreign tables.
    local: Client,
    /// The other side, as `postgres_fdw` sets its session.
    remote: Client,
    runtime: BatchRuntime,
    schemas: OrgSchemas,
    dir: std::path::PathBuf,
    version: u32,
}

impl Lake {
    async fn start(name: &str) -> Self {
        let url = std::env::var("SERVING_POSTGRES_URL")
            .expect("blocked: set SERVING_POSTGRES_URL to a disposable Postgres");
        let mut config: tokio_postgres::Config = url.parse().expect("SERVING_POSTGRES_URL");
        let admin = connect(&config).await;
        let database = format!("p1313_front_{name}_{}", std::process::id());
        must(
            &admin,
            &format!("DROP DATABASE IF EXISTS {database} WITH (FORCE)"),
        )
        .await;
        must(&admin, &format!("CREATE DATABASE {database}")).await;
        config.dbname(&database);
        let local = connect(&config).await;
        let remote = connect(&config).await;

        must(
            &local,
            "CREATE EXTENSION postgres_fdw;
             CREATE SCHEMA stair_link;
             CREATE SCHEMA org;
             CREATE COLLATION stair_link.lake (provider = libc, locale = 'C.UTF-8');
             CREATE SERVER stair_link FOREIGN DATA WRAPPER postgres_fdw
               OPTIONS (host 'nowhere', dbname 'lake', updatable 'false', fdw_tuple_cost '10');
             CREATE USER MAPPING FOR CURRENT_USER SERVER stair_link;",
        )
        .await;
        for (table, columns, rows, cell) in [
            ("t", T, T_ROWS, t_cell as fn(usize, usize) -> Stored),
            ("u", U, U_ROWS, u_cell),
        ] {
            let list = columns
                .iter()
                .map(|(name, ty)| {
                    let collation = match ty {
                        Text | Varchar => " COLLATE stair_link.lake",
                        _ => "",
                    };
                    format!("{name} {}{collation}", pg_type(*ty))
                })
                .collect::<Vec<_>>()
                .join(", ");
            let values = (0..rows)
                .map(|row| {
                    let cells = columns
                        .iter()
                        .enumerate()
                        .map(|(i, (_, ty))| quoted(pg_text(&cell(row, i), *ty).as_deref()))
                        .collect::<Vec<_>>();
                    format!("({})", cells.join(", "))
                })
                .collect::<Vec<_>>()
                .join(", ");
            must(
                &local,
                &format!(
                    "CREATE TABLE org.{table} ({list});
                     INSERT INTO org.{table} VALUES {values};
                     CREATE FOREIGN TABLE stair_link.{table} ({list}) SERVER stair_link
                       OPTIONS (schema_name 'org', table_name '{table}');"
                ),
            )
            .await;
        }
        // Joins and aggregates are to run on the Lake side wherever they can.
        must(
            &local,
            "SET enable_hashjoin = off; SET enable_mergejoin = off; SET enable_nestloop = off;
             SET TimeZone = 'America/New_York'",
        )
        .await;
        must(
            &remote,
            "SET search_path = pg_catalog; SET timezone = 'GMT'; SET datestyle = ISO;
             SET intervalstyle = postgres; SET extra_float_digits = 3",
        )
        .await;
        let version = must(&local, "SHOW server_version_num").await[0][0]
            .as_deref()
            .and_then(|v| v.parse::<u32>().ok())
            .expect("version")
            / 10_000;

        let dir = std::env::temp_dir().join(&database);
        let _ = std::fs::remove_dir_all(&dir);
        let schema = Arc::new(MemorySchemaProvider::new());
        for (name, columns, rows, cell) in [
            ("t", T, T_ROWS, t_cell as fn(usize, usize) -> Stored),
            ("u", U, U_ROWS, u_cell),
        ] {
            let table = iceberg_table(&dir, name, columns, rows, cell).await;
            let snapshot = table.metadata().current_snapshot_id();
            let named: Vec<(u32, String)> = declared(columns)
                .iter()
                .map(|c| (c.column_id, c.name.as_str().to_owned()))
                .collect();
            let provider = lake_table_provider(table, snapshot, &named).expect("provider");
            schema
                .register_table(name.to_owned(), provider)
                .expect("register");
        }
        Self {
            admin,
            database,
            local,
            remote,
            runtime: BatchRuntime::new(256 * 1024 * 1024),
            schemas: OrgSchemas::new().insert("org", schema),
            dir,
            version,
        }
    }

    async fn stop(self) {
        drop((self.local, self.remote));
        must(
            &self.admin,
            &format!("DROP DATABASE {} WITH (FORCE)", self.database),
        )
        .await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }

    /// The queries that `postgres_fdw` sends for `local`.
    async fn sent(&self, case: &Case) -> Vec<String> {
        let explain = "EXPLAIN (VERBOSE, COSTS OFF, FORMAT JSON)";
        let plan = if case.params.is_empty() {
            must(&self.local, &format!("{explain} {}", case.sql)).await
        } else {
            let types: Vec<&str> = case.params.iter().map(|(ty, _)| ty.as_str()).collect();
            let values: Vec<String> = case
                .params
                .iter()
                .map(|(_, value)| quoted(value.as_deref()))
                .collect();
            must(
                &self.local,
                &format!("PREPARE lq({}) AS {}", types.join(", "), case.sql),
            )
            .await;
            must(&self.local, "SET plan_cache_mode = force_generic_plan").await;
            let plan = must(
                &self.local,
                &format!("{explain} EXECUTE lq({})", values.join(", ")),
            )
            .await;
            must(&self.local, "DEALLOCATE lq; RESET plan_cache_mode").await;
            plan
        };
        fn walk(node: &serde_json::Value, found: &mut Vec<String>) {
            match node {
                serde_json::Value::Object(map) => {
                    for (key, value) in map {
                        match value.as_str() {
                            Some(sql) if key == "Remote SQL" => found.push(sql.to_owned()),
                            _ => walk(value, found),
                        }
                    }
                }
                serde_json::Value::Array(items) => {
                    items.iter().for_each(|item| walk(item, found));
                }
                _ => {}
            }
        }
        let json: serde_json::Value =
            serde_json::from_str(plan[0][0].as_deref().expect("a plan")).expect("json");
        let mut found = Vec::new();
        walk(&json, &mut found);
        found
    }

    /// The values of `$1..` in `sql`, each of the type that its cast names, in the text that
    /// `postgres_fdw` would send.
    async fn params_of(&self, sql: &str, case: &Case) -> Vec<Option<String>> {
        let mut pool: HashMap<&str, VecDeque<&Option<String>>> = HashMap::new();
        for (ty, value) in &case.params {
            pool.entry(ty.as_str()).or_default().push_back(value);
        }
        let mut params = Vec::new();
        for n in 1.. {
            let marker = format!("${n}::");
            let Some(at) = sql.find(&marker) else { break };
            let rest = &sql[at + marker.len()..];
            // The longest name, so that `integer[]` is not read as `integer`.
            let ty = pool
                .keys()
                .filter(|ty| rest.starts_with(**ty))
                .max_by_key(|ty| ty.len())
                .copied()
                .unwrap_or_else(|| panic!("no value for {marker} in {sql}"));
            let values = pool.get_mut(ty).expect("a queue");
            let value = values.pop_front().expect("a value");
            values.push_back(value);
            let sent = must(
                &self.local,
                &format!("SELECT ({}::{ty})::text", quoted(value.as_deref())),
            )
            .await;
            params.push(sent[0][0].clone());
        }
        params
    }

    async fn front(&self, sql: &str, types: &[FrontType]) -> Result<Vec<Vec<Cell>>, String> {
        let session = AdHocSession::build(&self.runtime, self.schemas.clone())
            .map_err(|err| err.to_string())?;
        let (_, plan) = session.plan(sql).await.map_err(|err| err.to_string())?;
        let batches: Vec<RecordBatch> = session
            .execute(plan)
            .map_err(|err| err.to_string())?
            .try_collect()
            .await
            .map_err(|err| err.to_string())?;
        let mut rows = Vec::new();
        for batch in batches {
            assert_eq!(batch.num_columns(), types.len(), "{sql}");
            let columns: Vec<Vec<Cell>> = batch
                .columns()
                .iter()
                .zip(types)
                .map(|(array, ty)| arrow_cells(array, *ty))
                .collect();
            rows.extend(
                (0..batch.num_rows())
                    .map(|i| columns.iter().map(|column| column[i].clone()).collect()),
            );
        }
        Ok(rows)
    }

    /// Runs what `postgres_fdw` sends for `case` on both sides. Differences go to `failures`.
    async fn check(&self, case: &Case, failures: &mut Vec<String>) -> Run {
        let mut run = Run::default();
        for sql in self.sent(case).await {
            run.queries += 1;
            let params = self.params_of(&sql, case).await;
            let query = match front_query(&sql, &params, &tables) {
                Ok(query) => query,
                Err(refusal) => {
                    failures.push(format!("refused: {refusal}\n  sent: {sql}"));
                    continue;
                }
            };
            run.forms.extend(query.forms().iter().copied());
            run.sorted_only |= query.sorted_only();
            let theirs = if params.is_empty() {
                text_rows(&self.remote, &sql).await
            } else {
                let values: Vec<String> = params.iter().map(|p| quoted(p.as_deref())).collect();
                must(&self.remote, &format!("PREPARE r AS {sql}")).await;
                let rows =
                    text_rows(&self.remote, &format!("EXECUTE r({})", values.join(", "))).await;
                must(&self.remote, "DEALLOCATE r").await;
                rows
            };
            let ours = self.front(query.sql(), query.types()).await;
            let context = format!("sent: {sql}\n  params: {params:?}\n  run: {}", query.sql());
            if case.fails {
                if let Ok(rows) = ours {
                    failures.push(format!("answered {rows:?}, not an error\n  {context}"));
                }
                continue;
            }
            let (theirs, mut ours) = match (theirs, ours) {
                (Ok(theirs), Ok(ours)) => (theirs, ours),
                (theirs, ours) => {
                    failures.push(format!(
                        "postgres: {:?}\n  front: {:?}\n  {context}",
                        theirs.map(|rows| rows.len()),
                        ours.map(|rows| rows.len()),
                    ));
                    continue;
                }
            };
            let mut theirs: Vec<Vec<Cell>> = theirs
                .iter()
                .map(|row| {
                    row.iter()
                        .zip(query.types())
                        .map(|(text, ty)| parsed(text.as_deref(), *ty))
                        .collect()
                })
                .collect();
            run.rows += theirs.len();
            // Where `postgres_fdw` leaves the order to Postgres, the rows have none here. Nor
            // have rows that tie on every sort key, on either side: the order counts only
            // where the keys are all the groups, all the columns, or hold the unique `id`.
            let total = query.sorted_only()
                || sql.contains(" GROUP BY ")
                || sql
                    .split_once(" ORDER BY ")
                    .is_some_and(|(_, keys)| keys.split(", ").any(|key| key.starts_with("id ")));
            if !(case.ordered && total && sql.contains(" ORDER BY ")) {
                theirs.sort();
                ours.sort();
            }
            if theirs != ours {
                let at = theirs
                    .iter()
                    .zip(&ours)
                    .position(|(a, b)| a != b)
                    .unwrap_or_else(|| theirs.len().min(ours.len()));
                failures.push(format!(
                    "postgres {} rows, front {}; first difference at {at}: {:?} / {:?}\n  {context}",
                    theirs.len(),
                    ours.len(),
                    theirs.get(at),
                    ours.get(at),
                ));
            }
        }
        run
    }
}

#[derive(Default)]
struct Run {
    queries: usize,
    rows: usize,
    sorted_only: bool,
    forms: BTreeSet<FrontForm>,
}

fn report(failures: &[String]) {
    assert!(
        failures.is_empty(),
        "{} differences, the first:\n{}",
        failures.len(),
        failures[..failures.len().min(12)].join("\n")
    );
}

// ---- the cases ----

/// A query over the foreign tables, with the values of its `$n`.
struct Case {
    sql: String,
    params: Vec<(String, Option<String>)>,
    /// The order of the rows is total, so both sides give the same sequence.
    ordered: bool,
    /// The front must answer an error.
    fails: bool,
}

fn q(sql: impl Into<String>) -> Case {
    Case {
        sql: sql.into(),
        params: Vec::new(),
        ordered: false,
        fails: false,
    }
}

fn ordered(sql: impl Into<String>) -> Case {
    Case {
        ordered: true,
        ..q(sql)
    }
}

fn with(sql: impl Into<String>, params: &[(&str, Option<String>)]) -> Case {
    Case {
        params: params
            .iter()
            .map(|(ty, value)| ((*ty).to_owned(), value.clone()))
            .collect(),
        ..q(sql)
    }
}

fn ids(condition: impl std::fmt::Display) -> Case {
    q(format!("SELECT id FROM stair_link.t WHERE {condition}"))
}

fn over(items: impl std::fmt::Display) -> Case {
    q(format!("SELECT {items} FROM stair_link.t"))
}

fn constant(value: &Stored, ty: LogicalType) -> String {
    format!("{}::{}", quoted(pg_text(value, ty).as_deref()), pg_type(ty))
}

/// Each pair of columns that the list compares, and each edge value on the right side, as a
/// constant and as a parameter.
fn comparisons(op: &str) -> Vec<Case> {
    let mut cases = Vec::new();
    for &(a, left) in FIRST {
        for &(b, right) in SECOND {
            if !front_comparable(left, right) {
                continue;
            }
            cases.push(ids(format!("{a} {op} {b}")));
            for value in edges(right) {
                cases.push(ids(format!("{a} {op} {}", constant(&value, right))));
                let mut case = ids(format!("{a} {op} $1"));
                case.params = vec![(pg_type(right).to_owned(), pg_text(&value, right))];
                cases.push(case);
            }
        }
    }
    cases
}

/// An array literal of Postgres with every element quoted.
fn array_text(values: &[Stored], ty: LogicalType) -> String {
    let elements: Vec<String> = values
        .iter()
        .map(|value| match pg_text(value, ty) {
            Some(text) => format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\"")),
            None => "NULL".to_owned(),
        })
        .collect();
    format!("{{{}}}", elements.join(","))
}

/// `= ANY` and `<> ALL` with a constant array, a parameter array and an array of parameters.
fn arrays(op: &str) -> Vec<Case> {
    let mut cases = Vec::new();
    for &(a, left) in FIRST {
        for &(_, right) in SECOND {
            if !front_comparable(left, right) {
                continue;
            }
            let values = edges(right);
            let (null, some) = values.split_last().expect("values");
            let lists: [&[Stored]; 4] = [
                &values,
                some,
                &some[..2.min(some.len())],
                std::slice::from_ref(null),
            ];
            for list in lists.iter().copied().chain([&[] as &[Stored]]) {
                let text = array_text(list, right);
                let ty = format!("{}[]", pg_type(right));
                cases.push(ids(format!("{a} {op} ({}::{ty})", quoted(Some(&text)))));
                let mut case = ids(format!("{a} {op} ($1)"));
                case.params = vec![(ty, Some(text))];
                cases.push(case);
            }
            let ty = pg_type(right);
            for pair in [[&some[0], &some[1]], [&some[some.len() - 1], null]] {
                let mut case = ids(format!("{a} {op} (ARRAY[$1, $2])"));
                case.params = pair
                    .map(|value| (ty.to_owned(), pg_text(value, right)))
                    .to_vec();
                cases.push(case);
            }
            cases.push(ids(format!("{a} {op} (NULL::{ty}[])")));
        }
    }
    cases
}

fn like(not: &str) -> Vec<Case> {
    let patterns = [
        "",
        "a",
        "A",
        "a%",
        "%a",
        "%a%",
        "_",
        "a_",
        "%",
        "%%",
        "__",
        "\\%",
        "\\_",
        "a\\%b",
        "a\\_b",
        "%\\\\",
        "a\\\\",
        "a\\\\b",
        "\\a",
        "%\\%%",
        "İ%",
        "%Σ",
        "ß",
        "é",
        "%\n%",
        "a_b",
        "a.%",
        "(%",
        "[%",
        "^a%",
        "%$",
        " %",
        "\t",
        "😀",
        "_\u{ffff}",
    ];
    let mut cases = Vec::new();
    for column in ["s", "v"] {
        for pattern in patterns {
            cases.push(ids(format!(
                "{column} {not} LIKE {}",
                quoted(Some(pattern))
            )));
        }
        for pattern in patterns.into_iter().map(Some).chain([None]) {
            let mut case = ids(format!("{column} {not} LIKE $1"));
            case.params = vec![("text".to_owned(), pattern.map(str::to_owned))];
            cases.push(case);
        }
        // A null pattern under `NOT` stays a null.
        cases.push(with(
            format!("SELECT id FROM stair_link.t WHERE NOT ({column} {not} LIKE $1)"),
            &[("text", None)],
        ));
        cases.push(ids(format!("{column} {not} LIKE 'a!%' ESCAPE '!'")));
        cases.push(ids(format!("{column} {not} LIKE '%!_!!' ESCAPE '!'")));
    }
    cases
}

/// A null and a false, seen as they are. Postgres computes the select list of a plain scan
/// itself, and sends a group key.
fn as_value(condition: &str) -> Case {
    q(format!(
        "SELECT {condition}, count(*) FROM stair_link.t GROUP BY 1"
    ))
}

/// Two memberships of one column in one condition, where a null and a false are not the same.
/// DataFusion joins such lists, and loses the null.
fn memberships() -> Vec<Case> {
    let mut cases = Vec::new();
    for (column, ty, [a, b, c]) in [
        ("i", "integer", ["0", "1", "2"]),
        ("s", "text", ["a", "b", "abc"]),
        ("d", "double precision", ["0", "0.5", "NaN"]),
    ] {
        let list = |items: &str| format!("'{{{items}}}'::{ty}[]");
        let (first, second) = (list(&format!("{a},{b}")), list(c));
        let with_null = list(&format!("{b},NULL"));
        let eq = |value: &str| format!("{column} = '{value}'::{ty}");
        let ne = |value: &str| format!("{column} <> '{value}'::{ty}");
        for condition in [
            format!("{column} <> ALL ({first}) OR {column} <> ALL ({with_null})"),
            format!("{column} <> ALL ({first}) OR {column} <> ALL ({second})"),
            format!("{column} <> ALL ({first}) AND {column} <> ALL ({with_null})"),
            format!("{column} = ANY ({first}) AND {column} <> ALL ({with_null})"),
            format!("{column} = ANY ({first}) AND {column} = ANY ({second})"),
            format!("{column} = ANY ({first}) OR {column} = ANY ({with_null})"),
            format!("({} OR {}) AND ({} OR {})", eq(a), eq(b), eq(c), eq(c)),
            format!("NOT ({}) OR NOT ({})", ne(a), ne(b)),
            format!("NOT ({column} = ANY ({first})) OR NOT ({column} = ANY ({second}))"),
        ] {
            for condition in [condition.clone(), format!("NOT ({condition})")] {
                cases.push(ids(&condition));
                cases.push(as_value(&condition));
            }
        }
    }
    for condition in [
        "(s LIKE 'a' OR s = 'b') AND (s = 'abc' OR s LIKE 'A')",
        "s NOT LIKE 'a' AND s NOT LIKE 'b'",
        "f = true AND f2 = false",
    ] {
        cases.push(as_value(condition));
        cases.push(as_value(&format!("NOT ({condition})")));
    }
    cases
}

/// The cases of one entry. A new entry does not compile without them.
fn cases(form: FrontForm) -> Vec<Case> {
    match form {
        FrontForm::Eq => comparisons("="),
        FrontForm::NotEq => comparisons("<>"),
        FrontForm::Lt => comparisons("<"),
        FrontForm::LtEq => comparisons("<="),
        FrontForm::Gt => comparisons(">"),
        FrontForm::GtEq => comparisons(">="),
        FrontForm::IsDistinctFrom => {
            let mut cases = comparisons("IS DISTINCT FROM");
            cases.push(ids("NOT (d IS DISTINCT FROM d2)"));
            cases
        }
        FrontForm::AnyArray => arrays("= ANY"),
        FrontForm::AllArray => arrays("<> ALL"),
        FrontForm::Like => like(""),
        FrontForm::NotLike => like("NOT"),
        FrontForm::IsNull => T
            .iter()
            .map(|(column, _)| ids(format!("{column} IS NULL")))
            .collect(),
        FrontForm::IsNotNull => T
            .iter()
            .map(|(column, _)| ids(format!("{column} IS NOT NULL")))
            .collect(),
        FrontForm::And => vec![
            ids("i > 0 AND b > 0"),
            ids("f AND f2"),
            ids("d > 0 AND d2 < 0 AND s > 'a'"),
            ids("(i > 0 OR f) AND (b < 0 OR f2)"),
        ],
        FrontForm::Or => vec![
            ids("f OR i IS NULL"),
            ids("d > 0 OR d2 < 0 OR s = 'a'"),
            ids("(i > 0 AND f) OR (b < 0 AND f2) OR ts > '2000-01-01'::timestamp"),
            q("SELECT (i = 1 OR f), count(*) FROM stair_link.t GROUP BY 1"),
        ],
        FrontForm::Not => memberships()
            .into_iter()
            .chain([
                ids("NOT f"),
                ids("NOT (i > 0 AND f)"),
                ids("NOT (s IS NULL OR f)"),
                ids("NOT (d = 'NaN'::double precision)"),
                ids("NOT (i = ANY ('{1,NULL}'::integer[]))"),
                ids("NOT (s LIKE 'a%' OR b > 0)"),
            ])
            .collect(),
        FrontForm::Case => vec![
            ids("(CASE WHEN f THEN i ELSE i2 END) > 0"),
            ids("(CASE WHEN f THEN i ELSE b END) = b2"),
            ids("(CASE WHEN f THEN b ELSE i END) >= 1"),
            ids("(CASE WHEN f THEN d ELSE d2 END) = d2"),
            ids("(CASE WHEN f THEN d ELSE i END) > 0"),
            ids("(CASE i WHEN 0 THEN s ELSE v END) = 'a'"),
            ids("(CASE d WHEN 0 THEN 1 WHEN 'NaN' THEN 2 ELSE 3 END) <> 3"),
            ids("(CASE WHEN i > 0 THEN 'pos'::text WHEN i < 0 THEN 'neg'::text END) IS NULL"),
            ids("(CASE WHEN f THEN ts ELSE ts2 END) > '2000-01-01'::timestamp"),
            ids("(CASE WHEN f THEN tz ELSE tz2 END) <= '2000-01-01+00'::timestamptz"),
            ids("CASE WHEN i IS NULL THEN f2 ELSE f END"),
            ids("(CASE WHEN f THEN NULL ELSE 7 END) = i"),
            q(
                "SELECT CASE WHEN i > 0 THEN 'pos' ELSE 'neg' END, count(*) \
               FROM stair_link.t GROUP BY 1 ORDER BY 1",
            ),
            q("SELECT CASE WHEN f THEN d END, count(*) FROM stair_link.t GROUP BY 1"),
            ordered("SELECT id FROM stair_link.t ORDER BY CASE WHEN f THEN d ELSE d2 END, id"),
        ],
        FrontForm::BooleanColumn => vec![
            ids("f"),
            ids("f2"),
            ids("NOT f2"),
            ids("f AND f2"),
            // A negated column that stands twice in one query.
            over("count(*) FILTER (WHERE NOT f2), sum(i) FILTER (WHERE NOT f2)"),
            over("count(*) FILTER (WHERE f2 = ANY ('{f,f}'::boolean[])), max(d)"),
        ],
        FrontForm::Constant => vec![
            q("SELECT 1 FROM stair_link.t"),
            ids("b >= '-9223372036854775808'::bigint"),
            ids("i > -2147483648"),
            ids("d = '-0'::double precision"),
            ids("d > -1.5"),
            ids("d < 1e308"),
            ids("tz > '0001-01-01 00:00:00+00'::timestamptz"),
            ids("tz < '9999-12-31 23:59:59.999999+00'::timestamptz"),
        ],
        FrontForm::Parameter => vec![
            with(
                "SELECT id FROM stair_link.t WHERE i = $1 OR s = $2 OR tz > $3",
                &[
                    ("integer", Some("1".into())),
                    ("text", Some("o'o".into())),
                    (
                        "timestamp with time zone",
                        Some("2020-01-01 00:00:00.5+00".into()),
                    ),
                ],
            ),
            with(
                "SELECT id FROM stair_link.t WHERE b = $1",
                &[("bigint", None)],
            ),
        ],
        FrontForm::Cast => vec![
            ids("i::bigint = b"),
            ids("i::double precision = d"),
            ids("b::double precision = d"),
            ids("b2::double precision = '9007199254740992'::double precision"),
            ids("b::double precision < d2"),
            q("SELECT b::double precision, count(*) FROM stair_link.t GROUP BY 1"),
            ordered("SELECT id FROM stair_link.t ORDER BY i::bigint, id"),
            over("max(i::bigint), min(b::double precision), count(*)"),
            with(
                "SELECT id FROM stair_link.t WHERE b = ($1)::bigint",
                &[("integer", Some("1".into()))],
            ),
        ],
        FrontForm::CountAll => vec![
            over("count(*)"),
            q("SELECT count(*) FROM stair_link.t WHERE i > 0"),
            q("SELECT count(*) FROM stair_link.t WHERE i > 0 AND i < 0"),
        ],
        FrontForm::Count => T
            .iter()
            .map(|(column, _)| over(format!("count({column})")))
            .collect(),
        FrontForm::CountDistinct => T
            .iter()
            .flat_map(|(column, _)| {
                [
                    over(format!("count(DISTINCT {column})")),
                    q(format!(
                        "SELECT f, count(DISTINCT {column}), count(*) \
                         FROM stair_link.t GROUP BY 1"
                    )),
                ]
            })
            .collect(),
        FrontForm::Min => extremes("min"),
        FrontForm::Max => extremes("max"),
        FrontForm::Sum => {
            let mut cases = vec![
                over("sum(i), sum(i2), sum(b), sum(b2), sum(dm)"),
                q("SELECT f, sum(i), sum(b), sum(dm) FROM stair_link.t GROUP BY 1"),
                q("SELECT id, sum(d) FROM stair_link.t \
                   WHERE d < 'Infinity'::double precision AND d > '-Infinity'::double precision \
                   GROUP BY 1"),
                q("SELECT sum(i), sum(b), sum(dm) FROM stair_link.t WHERE id < 0"),
                over("sum(d) FILTER (WHERE d = 'NaN'::double precision)"),
                ordered("SELECT s, sum(b) FROM stair_link.t GROUP BY s ORDER BY sum(b) DESC, s"),
                ordered("SELECT s, sum(dm) FROM stair_link.t GROUP BY s ORDER BY sum(dm), s"),
            ];
            // An infinite sum is an error, also where the sum is only compared.
            for sql in [
                "SELECT sum(d) FROM stair_link.t WHERE d = 'Infinity'::double precision",
                "SELECT sum(d) FROM stair_link.t WHERE d = '-Infinity'::double precision",
                "SELECT sum(d) FROM stair_link.t WHERE d > 1e308 AND d < 'Infinity'",
                "SELECT count(*) FROM stair_link.t WHERE d = 'Infinity' HAVING sum(d) > 0",
            ] {
                cases.push(Case {
                    fails: true,
                    ..q(sql)
                });
            }
            cases
        }
        FrontForm::Filter => vec![
            over("count(*) FILTER (WHERE i > 0), count(*)"),
            over("count(DISTINCT s) FILTER (WHERE f), count(i) FILTER (WHERE d > 0)"),
            over("max(d) FILTER (WHERE f), min(s) FILTER (WHERE i IS NULL)"),
            over("sum(i) FILTER (WHERE id < 0), sum(dm) FILTER (WHERE s LIKE 'a%')"),
            // Every aggregate with a condition inside groups.
            q(
                "SELECT i, count(*) FILTER (WHERE f), count(s) FILTER (WHERE f2), \
               count(DISTINCT s) FILTER (WHERE f), sum(b) FILTER (WHERE f2), \
               sum(dm) FILTER (WHERE f) FROM stair_link.t GROUP BY 1",
            ),
            q(
                "SELECT i, min(b) FILTER (WHERE f), max(s) FILTER (WHERE f2), \
               min(tz) FILTER (WHERE d > 0), max(d) FILTER (WHERE f), \
               min(d2) FILTER (WHERE s > 'a') FROM stair_link.t GROUP BY 1",
            ),
        ],
        FrontForm::GroupBy => {
            let mut cases: Vec<Case> = T
                .iter()
                .map(|(column, _)| {
                    q(format!(
                        "SELECT {column}, count(*) FROM stair_link.t GROUP BY {column}"
                    ))
                })
                .collect();
            cases.extend([
                q("SELECT d, f, count(*) FROM stair_link.t GROUP BY 1, 2"),
                q("SELECT i > 0, count(*) FROM stair_link.t GROUP BY 1"),
                q("SELECT count(*) FROM stair_link.t GROUP BY dm"),
            ]);
            // Keys that DataFusion folds into constants, over some rows and over none.
            for key in [
                "'x'::text",
                "NULL::boolean",
                "(f2 IS NULL) IS NULL",
                "v <> ALL ('{}'::text[])",
            ] {
                for rows in ["id >= 0", "id < 0"] {
                    for tail in ["", "HAVING count(*) > 1", "HAVING max(i) IS NULL"] {
                        cases.push(q(format!(
                            "SELECT {key}, count(*) FROM stair_link.t WHERE {rows} GROUP BY 1 {tail}"
                        )));
                    }
                    cases.push(q(format!(
                        "SELECT {key} FROM stair_link.t WHERE {rows} GROUP BY 1"
                    )));
                }
            }
            cases
        }
        FrontForm::Having => vec![
            q("SELECT s, count(*) FROM stair_link.t GROUP BY s HAVING count(*) > 2"),
            q("SELECT d, count(*) FROM stair_link.t GROUP BY d HAVING d >= 0"),
            q("SELECT f, i FROM stair_link.t GROUP BY f, i HAVING min(d) > 0"),
            q("SELECT i, sum(i2) FROM stair_link.t GROUP BY i HAVING sum(i2) > 5"),
            q("SELECT i, count(*) FROM stair_link.t GROUP BY i HAVING max(s) > 'a'"),
            q("SELECT i, sum(dm) FROM stair_link.t GROUP BY i HAVING sum(dm) = 0"),
            q("SELECT count(*) FROM stair_link.t HAVING count(*) > 1000"),
        ],
        FrontForm::OrderBy => {
            let mut cases = Vec::new();
            for &(column, _) in T {
                for direction in ["ASC", "DESC"] {
                    for nulls in ["", "NULLS FIRST", "NULLS LAST"] {
                        cases.push(ordered(format!(
                            "SELECT id, {column} FROM stair_link.t \
                             ORDER BY {column} {direction} {nulls}, id"
                        )));
                    }
                }
                cases.push(ordered(format!(
                    "SELECT {column} FROM stair_link.t ORDER BY {column}"
                )));
            }
            cases.extend([
                ordered("SELECT ts, tz, id FROM stair_link.t ORDER BY ts, tz DESC, id"),
                ordered(
                    "SELECT s, count(*) FROM stair_link.t GROUP BY s ORDER BY count(*) DESC, s",
                ),
                ordered("SELECT d, count(*) FROM stair_link.t GROUP BY d ORDER BY d DESC"),
                over("max(tz)"),
                over("min(d)"),
            ]);
            cases
        }
        FrontForm::Limit => {
            let mut cases: Vec<Case> = [0, 1, 5, 1000]
                .map(|n| ordered(format!("SELECT id FROM stair_link.t ORDER BY id LIMIT {n}")))
                .into();
            for n in [Some("3"), None] {
                let mut case = with(
                    "SELECT id FROM stair_link.t ORDER BY id LIMIT $1",
                    &[("bigint", n.map(str::to_owned))],
                );
                case.ordered = true;
                cases.push(case);
            }
            cases.push(ordered(
                "SELECT i, count(*) FROM stair_link.t GROUP BY i ORDER BY i LIMIT 2",
            ));
            cases
        }
        FrontForm::Offset => {
            let mut case = with(
                "SELECT id FROM stair_link.t ORDER BY id LIMIT $1 OFFSET $2",
                &[("bigint", Some("4".into())), ("bigint", Some("4".into()))],
            );
            case.ordered = true;
            vec![
                ordered("SELECT id FROM stair_link.t ORDER BY id LIMIT 5 OFFSET 3"),
                ordered("SELECT id FROM stair_link.t ORDER BY id LIMIT 5 OFFSET 1000"),
                ordered("SELECT id FROM stair_link.t ORDER BY id OFFSET 80"),
                case,
            ]
        }
        FrontForm::InnerJoin => vec![
            join("JOIN", "a.i = b.i"),
            join("JOIN", "a.d = b.d"),
            join("JOIN", "a.s = b.s"),
            join("JOIN", "a.i = b.i AND a.f AND b.d > 0"),
            join("JOIN", "a.i > b.i"),
            join("JOIN", "a.b = b.i"),
            q(
                "SELECT a.i, count(*), sum(a.b), max(b.s) FROM stair_link.t a \
               JOIN stair_link.u b ON a.i = b.i GROUP BY a.i",
            ),
            q(
                "SELECT count(*) FROM stair_link.t a, stair_link.u b, stair_link.t c \
               WHERE a.i = b.i AND b.i = c.i",
            ),
            q("SELECT count(*) FROM stair_link.t a CROSS JOIN stair_link.u b"),
        ],
        FrontForm::LeftJoin => vec![
            join("LEFT JOIN", "a.i = b.i"),
            join("LEFT JOIN", "a.d = b.d AND b.s <> 'a'"),
            join("LEFT JOIN", "a.s = b.s AND a.i > 0"),
            q("SELECT a.id, z.s FROM stair_link.t a LEFT JOIN \
               (SELECT b.i, c.s FROM stair_link.u b JOIN stair_link.u c ON b.i = c.i \
                WHERE b.s = 'a') z ON a.i = z.i WHERE z.s IS NULL"),
            q(
                "SELECT a.i, count(b.i) FROM stair_link.t a LEFT JOIN stair_link.u b \
               ON a.i = b.i GROUP BY a.i",
            ),
        ],
        // `postgres_fdw` writes these as left joins.
        FrontForm::RightJoin => vec![
            join("RIGHT JOIN", "a.i = b.i"),
            join("RIGHT JOIN", "a.d = b.d AND a.f"),
        ],
        FrontForm::FullJoin => vec![
            join("FULL JOIN", "a.i = b.i"),
            join("FULL JOIN", "a.d = b.d"),
            join("FULL JOIN", "a.s = b.s"),
            q(
                "SELECT a.id, b.id FROM (SELECT * FROM stair_link.t WHERE i > 0) a FULL JOIN \
               (SELECT * FROM stair_link.u WHERE d > 0) b ON a.i = b.i",
            ),
            q("SELECT count(*), count(a.id), count(b.id) FROM \
               (SELECT * FROM stair_link.t WHERE f) a FULL JOIN stair_link.u b ON a.s = b.s"),
        ],
        FrontForm::Exists => [
            "EXISTS (SELECT 1 FROM stair_link.u b WHERE b.i = a.i)",
            "EXISTS (SELECT 1 FROM stair_link.u b WHERE b.i = a.i AND b.s = 'a') AND a.d > 0",
            "EXISTS (SELECT 1 FROM stair_link.u b WHERE b.d = a.d)",
            "EXISTS (SELECT 1 FROM stair_link.u b WHERE b.s = a.s AND b.i = a.i)",
            "a.i IN (SELECT i FROM stair_link.u WHERE s <> 'a')",
            "a.d IN (SELECT d FROM stair_link.u)",
        ]
        .map(|exists| q(format!("SELECT a.id FROM stair_link.t a WHERE {exists}")))
        .into(),
    }
}

fn extremes(function: &str) -> Vec<Case> {
    // Several extremes of doubles in one query, which sort one input in opposite ways.
    let mut cases = vec![
        over("min(d), max(d), min(d2), max(d2), sum(dm), count(*)"),
        q("SELECT i, min(d), max(d), max(d2), count(DISTINCT d) FROM stair_link.t GROUP BY 1"),
        q(
            "SELECT i, min(d) FILTER (WHERE f), max(d) FILTER (WHERE f2), \
           sum(dm) FILTER (WHERE f) FROM stair_link.t GROUP BY 1",
        ),
        ordered(format!(
            "SELECT i, {function}(d) FROM stair_link.t GROUP BY i ORDER BY {function}(d), i"
        )),
        q(format!(
            "SELECT i, {function}(d) FROM stair_link.t GROUP BY i HAVING {function}(d) > 0"
        )),
    ];
    for column in ["i", "b", "d", "d2", "dm", "s", "v", "ts", "tz"] {
        cases.push(over(format!("{function}({column}), count(*)")));
        cases.push(over(format!("{function}({column})")));
        cases.push(q(format!(
            "SELECT f, i, {function}({column}), count(*) FROM stair_link.t GROUP BY 1, 2"
        )));
        cases.push(q(format!(
            "SELECT {function}({column}), count(*) FROM stair_link.t WHERE id < 0"
        )));
    }
    cases
}

fn join(kind: &str, on: &str) -> Case {
    q(format!(
        "SELECT a.id, b.id, b.s, b.d FROM stair_link.t a {kind} stair_link.u b ON {on}"
    ))
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn p1313_each_entry_answers_as_postgres_does() {
    let lake = Lake::start("entries").await;
    let mut failures = Vec::new();
    let (mut queries, mut rows) = (0, 0);
    for &form in FrontForm::ALL {
        let mut seen = BTreeSet::new();
        for case in cases(form) {
            let run = lake.check(&case, &mut failures).await;
            queries += run.queries;
            rows += run.rows;
            seen.extend(run.forms);
        }
        // Postgres 16 sends no `EXISTS`, and neither version sends a right join.
        let sent = match form {
            FrontForm::Exists => lake.version >= 17,
            FrontForm::RightJoin => false,
            _ => true,
        };
        if sent && !seen.contains(&form) {
            failures.push(format!("no query of {form:?} used it: {seen:?}"));
        }
    }

    // A right join is on the list, and `postgres_fdw` never sends one: this text is by hand.
    let sql = "SELECT r1.id, r2.id FROM (org.t r1 RIGHT JOIN org.u r2 ON (((r1.i = r2.i))))";
    let query = front_query(sql, &[], &tables).expect("a right join");
    assert!(query.forms().contains(&FrontForm::RightJoin));
    let theirs: Vec<Vec<Cell>> = must(&lake.remote, sql)
        .await
        .iter()
        .map(|row| {
            row.iter()
                .zip(query.types())
                .map(|(text, ty)| parsed(text.as_deref(), *ty))
                .collect()
        })
        .collect();
    let mut ours = lake.front(query.sql(), query.types()).await.expect("runs");
    let mut theirs = theirs;
    theirs.sort();
    ours.sort();
    assert_eq!(theirs, ours);

    // The times again in a session east of UTC, which writes its constants another way.
    must(&lake.local, "SET TimeZone = 'Asia/Kolkata'").await;
    for case in comparisons(">=")
        .into_iter()
        .chain(arrays("= ANY"))
        .filter(|case| case.sql.contains("WHERE tz "))
    {
        let run = lake.check(&case, &mut failures).await;
        queries += run.queries;
        rows += run.rows;
    }

    // The sorted form that the front runs with a limit first.
    let run = lake.check(&over("max(tz)"), &mut failures).await;
    if !run.sorted_only {
        failures.push("max(tz) is sent as a sorted query".to_owned());
    }
    println!(
        "Postgres {}: {queries} queries, {rows} rows compared",
        lake.version
    );
    lake.stop().await;
    report(&failures);
}

// ---- random queries ----

/// xorshift64: the queries of one seed are the same on every run.
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }

    fn of<'a, X>(&mut self, items: &'a [X]) -> &'a X {
        &items[self.below(items.len())]
    }
}

struct Generator {
    random: Random,
    /// `Some`: constants become parameters, and these are their values.
    params: Option<Vec<(String, Option<String>)>>,
}

impl Generator {
    fn value(&mut self, ty: LogicalType) -> String {
        let values = edges(ty);
        let value = self.random.of(&values).clone();
        match &mut self.params {
            Some(params) => {
                params.push((pg_type(ty).to_owned(), pg_text(&value, ty)));
                format!("${}", params.len())
            }
            None => constant(&value, ty),
        }
    }

    fn column(&mut self, ty: LogicalType, alias: &str) -> String {
        let names: Vec<&str> = T
            .iter()
            .filter(|(name, of)| *of == ty && *name != "id")
            .map(|(name, _)| *name)
            .collect();
        format!("{alias}{}", self.random.of(&names))
    }

    fn comparable(&mut self, ty: LogicalType) -> LogicalType {
        let others: Vec<LogicalType> = FIRST
            .iter()
            .map(|(_, other)| *other)
            .filter(|other| front_comparable(ty, *other))
            .collect();
        *self.random.of(&others)
    }

    /// A test of one column against few values, so that a condition holds several of one
    /// column and the same value in more than one.
    fn membership(&mut self, alias: &str) -> String {
        let (column, ty, values) = *self.random.of(&[
            ("i", "integer", ["0", "1", "2"]),
            ("s", "text", ["a", "b", "abc"]),
            ("d", "double precision", ["0", "0.5", "NaN"]),
        ]);
        let value = *self.random.of(&values);
        match self.random.below(5) {
            0 => format!("{alias}{column} = '{value}'::{ty}"),
            1 => format!("{alias}{column} <> '{value}'::{ty}"),
            2 if ty == "text" => format!("{alias}{column} LIKE '{value}'"),
            _ => {
                let items: Vec<&str> = (0..1 + self.random.below(3))
                    .map(|_| *self.random.of(&[values[0], values[1], values[2], "NULL"]))
                    .collect();
                let op = *self.random.of(&["= ANY", "<> ALL"]);
                format!("{alias}{column} {op} ('{{{}}}'::{ty}[])", items.join(","))
            }
        }
    }

    fn atom(&mut self, alias: &str) -> String {
        if self.random.below(4) == 0 {
            return self.membership(alias);
        }
        let ty = self.random.of(FIRST).1;
        let column = self.column(ty, alias);
        let op = *self
            .random
            .of(&["=", "<>", "<", "<=", ">", ">=", "IS DISTINCT FROM"]);
        match self.random.below(10) {
            0 => format!("{column} IS NULL"),
            1 => format!("{column} IS NOT NULL"),
            2 => {
                let other = self.comparable(ty);
                format!("{column} {op} {}", self.column(other, alias))
            }
            3 if matches!(ty, Text | Varchar) => {
                let not = *self.random.of(&["", "NOT"]);
                let pattern = *self
                    .random
                    .of(&["a%", "%b", "%_%", "a_b", "\\%", "%\\\\%", "", "İ%", "%\n%"]);
                let pattern = match &mut self.params {
                    Some(params) => {
                        params.push(("text".to_owned(), Some(pattern.to_owned())));
                        format!("${}", params.len())
                    }
                    None => quoted(Some(pattern)),
                };
                format!("{column} {not} LIKE {pattern}")
            }
            4 => {
                let other = self.comparable(ty);
                let items: Vec<Stored> = (0..self.random.below(4))
                    .map(|_| self.random.of(&edges(other)).clone())
                    .collect();
                let array = quoted(Some(&array_text(&items, other)));
                let op = *self.random.of(&["= ANY", "<> ALL"]);
                format!("{column} {op} ({array}::{}[])", pg_type(other))
            }
            5 => {
                let other = self.comparable(ty);
                let (a, b) = (self.column(ty, alias), self.column(ty, alias));
                format!(
                    "(CASE WHEN {alias}f THEN {a} ELSE {b} END) {op} {}",
                    self.value(other)
                )
            }
            6 => format!(
                "{} {op} {alias}d",
                format_args!(
                    "{}::double precision",
                    self.random.of(&[format!("{alias}i"), format!("{alias}b")])
                )
            ),
            _ => {
                let other = self.comparable(ty);
                format!("{column} {op} {}", self.value(other))
            }
        }
    }

    fn condition(&mut self, alias: &str, depth: usize) -> String {
        if depth == 0 || self.random.below(2) == 0 {
            return self.atom(alias);
        }
        let left = self.condition(alias, depth - 1);
        match self.random.below(7) {
            0 => format!("NOT ({left})"),
            1 | 2 => format!("({left} AND {})", self.condition(alias, depth - 1)),
            3 | 4 => format!("({left} OR {})", self.condition(alias, depth - 1)),
            5 => {
                let right = self.condition(alias, depth - 1);
                let op = *self.random.of(&["=", "<>", "IS DISTINCT FROM"]);
                format!("(({left}) {op} ({right}))")
            }
            _ => {
                let [then, otherwise] = [(); 2].map(|()| self.condition(alias, depth - 1));
                match self.random.below(3) {
                    0 => format!("(CASE WHEN {left} THEN {then} END)"),
                    1 => format!("(CASE WHEN {left} THEN {then} ELSE {otherwise} END)"),
                    _ => format!("(({left}) IS NULL)"),
                }
            }
        }
    }

    /// A `FILTER` for an aggregate, half of the time.
    fn filter(&mut self) -> String {
        if self.random.below(2) == 0 {
            return String::new();
        }
        format!(" FILTER (WHERE {})", self.condition("", 1))
    }

    fn column_name(&mut self) -> &'static str {
        T[1 + self.random.below(T.len() - 1)].0
    }

    fn query(&mut self) -> (String, bool) {
        match self.random.below(4) {
            0 => {
                let (a, b) = (self.column_name(), self.column_name());
                let condition = self.condition("", 3);
                let direction = *self.random.of(&["ASC", "DESC"]);
                let nulls = *self.random.of(&["", "NULLS FIRST", "NULLS LAST"]);
                let mut sql = format!(
                    "SELECT id, {a}, {b} FROM stair_link.t WHERE {condition} \
                     ORDER BY {a} {direction} {nulls}, id"
                );
                if self.random.below(2) == 0 {
                    sql.push_str(&format!(" LIMIT {}", self.random.below(20)));
                    if self.random.below(2) == 0 {
                        sql.push_str(&format!(" OFFSET {}", self.random.below(10)));
                    }
                }
                (sql, true)
            }
            1 => {
                let (key, key2) = (self.column_name(), self.column_name());
                let of = self.column_name();
                let extreme = *self.random.of(&["i", "b", "d", "d2", "s", "v", "ts", "tz"]);
                let sum = *self.random.of(&["i", "b", "dm"]);
                let function = *self.random.of(&["min", "max"]);
                let condition = self.condition("", 2);
                let [counted, chosen, summed] = [(); 3].map(|()| self.filter());
                let least = self.random.below(3);
                (
                    format!(
                        "SELECT {key}, {key2}, count(*), count({of}), \
                         count(DISTINCT {of}){counted}, {function}({extreme}){chosen}, \
                         min(d){counted}, max(d){summed}, sum({sum}){summed} FROM stair_link.t \
                         WHERE {condition} GROUP BY {key}, {key2} HAVING count(*) > {least} \
                         ORDER BY {key}, {key2}"
                    ),
                    true,
                )
            }
            2 => {
                let kind = *self
                    .random
                    .of(&["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]);
                let on = *self.random.of(&["a.i = b.i", "a.s = b.s", "a.d = b.d"]);
                let condition = self.condition("a.", 2);
                (
                    format!(
                        "SELECT a.id, b.id, b.s FROM stair_link.t a {kind} stair_link.u b \
                         ON {on} WHERE {condition}"
                    ),
                    false,
                )
            }
            _ => {
                let filter = self.condition("a.", 2);
                let condition = self.condition("a.", 1);
                // A group key, where a null and a false differ.
                let value = self.condition("a.", 3);
                (
                    format!(
                        "SELECT {value}, count(*), count(*) FILTER (WHERE {filter}), max(a.d), \
                         sum(a.b) FROM stair_link.t a WHERE {condition} GROUP BY 1"
                    ),
                    false,
                )
            }
        }
    }
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn p1313_random_queries_answer_as_postgres_does() {
    let seed = std::env::var("P1313_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or_else(|| {
            std::time::UNIX_EPOCH
                .elapsed()
                .map_or(1, |since| since.as_nanos() as u64 | 1)
        });
    println!("P1313_SEED={seed}");
    let lake = Lake::start("random").await;
    let mut generator = Generator {
        random: Random(seed),
        params: None,
    };
    let mut failures = Vec::new();
    let (mut ran, mut queries, mut rows) = (0, 0, 0);
    while ran < 300 {
        generator.params = (generator.random.below(2) == 0).then(Vec::new);
        let (sql, is_ordered) = generator.query();
        let case = Case {
            sql,
            params: generator.params.take().unwrap_or_default(),
            ordered: is_ordered,
            fails: false,
        };
        let run = lake.check(&case, &mut failures).await;
        // A condition that Postgres knows to be empty sends nothing.
        if run.queries > 0 {
            ran += 1;
        }
        queries += run.queries;
        rows += run.rows;
    }
    println!(
        "Postgres {}: {queries} queries, {rows} rows compared",
        lake.version
    );
    lake.stop().await;
    if !failures.is_empty() {
        println!("P1313_SEED={seed}");
    }
    report(&failures);
}

// ---- all else is refused ----

/// The column of `t` that holds each type, by its name in `pg_type`.
const COLUMN_OF: &[(&str, &str)] = &[
    ("int4", "i"),
    ("int8", "b"),
    ("float8", "d"),
    ("bool", "f"),
    ("text", "s"),
    ("varchar", "v"),
    ("timestamp", "ts"),
    ("timestamptz", "tz"),
    ("bytea", "bin"),
];

fn argument(typname: &str, type_sql: &str) -> (String, bool) {
    match COLUMN_OF.iter().find(|(of, _)| *of == typname) {
        Some((_, column)) => ((*column).to_owned(), true),
        None if typname == "any" => ("i".to_owned(), true),
        None => (format!("NULL::{type_sql}"), false),
    }
}

fn listed_comparison(left: &str, right: &str) -> bool {
    let class = |ty: &str| match ty {
        "int4" | "int8" | "float8" => Some(0),
        "text" | "varchar" => Some(1),
        "bool" => Some(2),
        "timestamp" => Some(3),
        "timestamptz" => Some(4),
        _ => None,
    };
    class(left).is_some() && class(left) == class(right)
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn p1313_what_is_not_on_the_list_is_refused() {
    let lake = Lake::start("refusals").await;
    let mut failures = Vec::new();
    let mut checked = 0;
    let mut unnamed = 0;
    let mut check = |sql: String, name: &str, listed: bool, on_columns: bool| {
        checked += 1;
        match (front_query(&sql, &[], &tables), listed) {
            (Ok(_), true) => {}
            (Ok(_), false) => failures.push(format!("answered: {sql}")),
            (Err(err), true) => failures.push(format!("refused: {err}: {sql}")),
            (Err(FrontRefusal::NotOnList { what, .. }), false) => {
                if on_columns && !what.contains(name) {
                    failures.push(format!("`{what}` does not name {name}: {sql}"));
                }
            }
            (Err(_), false) => unnamed += usize::from(on_columns),
        }
    };

    let operators = must(
        &lake.local,
        "SELECT o.oprname, l.typname, format_type(l.oid, NULL), r.typname,
                format_type(r.oid, NULL)
         FROM pg_operator o JOIN pg_proc p ON p.oid = o.oprcode
         LEFT JOIN pg_type l ON l.oid = o.oprleft JOIN pg_type r ON r.oid = o.oprright
         WHERE o.oid < 16384 AND p.provolatile = 'i'",
    )
    .await;
    for row in &operators {
        let text = |i: usize| row[i].as_deref();
        let name = text(0).expect("name");
        let is_like = matches!(name, "~~" | "!~~");
        let (mut right, mut right_column) =
            argument(text(3).expect("right"), text(4).expect("right"));
        if is_like {
            // The pattern is a constant.
            right = format!("'a'::{}", text(4).expect("right"));
            right_column = true;
        }
        let (condition, listed, on_columns) = match text(1) {
            Some(left_name) => {
                let (left, left_column) = argument(left_name, text(2).expect("left"));
                let right_name = text(3).expect("right");
                let compared = matches!(name, "=" | "<>" | "<" | "<=" | ">" | ">=")
                    && listed_comparison(left_name, right_name);
                let liked = is_like && left_name == "text" && right_name == "text";
                (
                    format!("{left} {name} {right}"),
                    compared || liked,
                    left_column && right_column,
                )
            }
            None => (format!("{name} {right}"), false, right_column),
        };
        let sql = format!("SELECT id FROM org.t WHERE (({condition}) IS NOT NULL)");
        check(sql, name, listed, on_columns);
    }

    let functions = must(
        &lake.local,
        "SELECT p.proname, quote_ident(p.proname), p.prokind,
                (SELECT string_agg(t.typname || '/' || format_type(t.oid, NULL), ';' ORDER BY a.n)
                 FROM unnest(p.proargtypes) WITH ORDINALITY a(oid, n)
                 JOIN pg_type t ON t.oid = a.oid)
         FROM pg_proc p JOIN pg_namespace ns ON ns.oid = p.pronamespace
         WHERE ns.nspname = 'pg_catalog' AND p.oid < 16384 AND p.provolatile = 'i'",
    )
    .await;
    for row in &functions {
        let name = row[0].as_deref().expect("name");
        let written = row[1].as_deref().expect("name");
        let kind = row[2].as_deref().expect("kind");
        let types: Vec<(&str, &str)> = row[3]
            .as_deref()
            .map(|types| {
                types
                    .split(';')
                    .map(|ty| ty.split_once('/').expect("a type"))
                    .collect()
            })
            .unwrap_or_default();
        let arguments: Vec<(String, bool)> = types
            .iter()
            .map(|(typname, sql)| argument(typname, sql))
            .collect();
        let on_columns = arguments.iter().all(|(_, column)| *column);
        let mut list = arguments
            .iter()
            .map(|(argument, _)| argument.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let only = match types.as_slice() {
            [(typname, _)] => Some(*typname),
            _ => None,
        };
        let listed = kind == "a"
            && match name {
                "count" => types.is_empty() || only == Some("any"),
                "min" | "max" => matches!(
                    only,
                    Some("int4" | "int8" | "float8" | "text" | "timestamp" | "timestamptz")
                ),
                "sum" => matches!(only, Some("int4" | "int8" | "float8")),
                _ => false,
            };
        if list.is_empty() && kind == "a" {
            list.push('*');
        }
        let call = format!("{written}({list})");
        let sql = if kind == "f" {
            format!("SELECT id FROM org.t WHERE (({call}) IS NOT NULL)")
        } else {
            format!("SELECT {call} FROM org.t")
        };
        check(sql, name, listed, on_columns);
    }

    let casts = must(
        &lake.local,
        "SELECT s.typname, format_type(s.oid, NULL), t.typname, format_type(t.oid, NULL)
         FROM pg_cast c JOIN pg_type s ON s.oid = c.castsource
         JOIN pg_type t ON t.oid = c.casttarget LEFT JOIN pg_proc p ON p.oid = c.castfunc
         WHERE c.oid < 16384 AND (c.castfunc = 0 OR p.provolatile = 'i')",
    )
    .await;
    for row in &casts {
        let text = |i: usize| row[i].as_deref().expect("a type");
        let (source, on_columns) = argument(text(0), text(1));
        let listed = matches!(
            (text(0), text(2)),
            ("int4", "int8") | ("int4", "float8") | ("int8", "float8")
        );
        let sql = format!(
            "SELECT id FROM org.t WHERE ((({source})::{}) IS NOT NULL)",
            text(3)
        );
        check(sql, "cast(", listed, on_columns);
    }

    println!(
        "Postgres {}: {} operators, {} functions, {} casts; {checked} checked, \
         {unnamed} refused without a name",
        lake.version,
        operators.len(),
        functions.len(),
        casts.len()
    );
    lake.stop().await;
    report(&failures);
}
