// SPDX-License-Identifier: Apache-2.0
//! Moves a Lake table's saved rows, which apps inserted through the project's database, into its
//! change log (P13.13 D4, DL-7, PD3). From there they are like rows of the Table API.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use stair_codec::{Cell, ColumnId, LakeLayout, LakeType, LayoutSpec, encode_put};
use stair_log::{LogRecord, SavedRows, StreamId};
use tokio_util::sync::CancellationToken;

use super::stop::{LakeCause, LakeStop, permanent};
use crate::metrics;
use crate::pg_text::parse_value;

/// The wait after a round that moved nothing.
const IDLE: Duration = Duration::from_secs(1);

/// The layout's live columns in the order of the table's: ids only grow, and a table only gains
/// columns at its end.
type Columns = [(ColumnId, LakeType)];

/// Moves `table`'s saved rows until `cancel`, at once while it finds any and each second else.
///
/// # Errors
///
/// `NewerRevision` for a row with more cells than the layout: the task starts again with the new
/// layout, and the row waits.
pub(crate) async fn run_mover<L: SavedRows>(
    log: Arc<L>,
    table: [u8; 16],
    stream: StreamId,
    layout: LakeLayout,
    cancel: CancellationToken,
) -> Result<(), LakeStop> {
    let spec = LayoutSpec::from(layout.clone());
    let columns: Vec<_> = spec
        .columns
        .iter()
        .filter(|column| column.dropped_in.is_none())
        .map(|column| (column.id, column.ty))
        .collect();
    let mut wait = Duration::ZERO;
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep(wait) => {}
        }
        let moved = move_portion(&*log, table, &stream, &layout, &columns).await?;
        wait = if moved { Duration::ZERO } else { IDLE };
    }
}

/// One portion. `true` when its rows were moved or refused, so more may wait.
async fn move_portion<L: SavedRows>(
    log: &L,
    table: [u8; 16],
    stream: &StreamId,
    layout: &LakeLayout,
    columns: &Columns,
) -> Result<bool, LakeStop> {
    let rows = match log.saved_rows(table).await {
        Ok(rows) => rows,
        Err(error) => {
            tracing::warn!(%error, "lake.saved_rows_unread");
            return Ok(false);
        }
    };
    let found = !rows.is_empty();
    let arrived = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| i64::try_from(since.as_micros()).ok())
        .unwrap_or(1);
    let (mut records, mut ids) = (Vec::new(), Vec::new());
    for row in rows {
        if row.cells.len() > columns.len() {
            return Err(permanent(LakeCause::NewerRevision));
        }
        match record(layout, columns, arrived, &row.cells) {
            Ok(record) => {
                records.push(record);
                ids.push(row.id);
            }
            Err(reason) => {
                if let Err(error) = log.refuse_saved(row.id, &reason).await {
                    tracing::warn!(%error, "lake.saved_row_not_refused");
                    return Ok(false);
                }
                metrics::saved_row_refused();
                tracing::warn!(row = row.id, reason, "lake.saved_row_refused");
            }
        }
    }
    if !records.is_empty()
        && let Err(error) = log.append_saved(stream, &records, &ids).await
    {
        // The next read tells what happened, also after an unknown outcome.
        tracing::warn!(%error, "lake.saved_rows_not_moved");
        return Ok(false);
    }
    Ok(found)
}

/// The record of one row, or why it cannot be one. The reason holds no cell value.
fn record(
    layout: &LakeLayout,
    columns: &Columns,
    arrived_at_us: i64,
    cells: &[Option<String>],
) -> Result<LogRecord, String> {
    // A row that was saved before a new column has fewer cells: the column is null.
    let cells = columns
        .iter()
        .zip(cells)
        .filter_map(|(&(column, ty), text)| Some((column, ty, text.as_deref()?)))
        .map(
            |(column, ty, text)| match parse_value(ty, text.as_bytes()) {
                Some(value) => Ok(Cell { column, value }),
                None => Err(format!("column {} does not parse", column.get())),
            },
        )
        .collect::<Result<_, _>>()?;
    let put = encode_put(layout, arrived_at_us, cells).map_err(|error| error.to_string())?;
    Ok(LogRecord {
        key: put.key,
        value: Some(put.value),
    })
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;
    use stair_codec::{
        Decoded, LakeColumn, Revision, TS_MAX_US, TS_MIN_US, TableId, Value, decode,
    };
    use stair_log::{Fault, LogRead, MemLog, Partition, ReadFrom};

    use super::*;

    const TABLE: [u8; 16] = [0x13; 16];
    const WAIT: Duration = Duration::from_secs(20);

    fn cid(n: u32) -> ColumnId {
        ColumnId::new(n).expect("column id")
    }

    /// Columns 1 to `n` of `(type, nullable, added in)`, keyed by `key`.
    fn layout_of(columns: &[(LakeType, bool, u32)], key: &[u32]) -> LakeLayout {
        let revision = |n| Revision::new(n).expect("revision");
        LakeLayout::new(LayoutSpec {
            table: TableId(TABLE),
            revision: revision(columns.iter().map(|c| c.2).max().expect("columns")),
            stream: stair_codec::StreamKind::TableApi,
            columns: (1..)
                .zip(columns)
                .map(|(id, &(ty, nullable, added))| LakeColumn {
                    id: cid(id),
                    ty,
                    nullable,
                    added_in: revision(added),
                    dropped_in: None,
                })
                .collect(),
            key: key.iter().copied().map(cid).collect(),
            record_id_inputs: Vec::new(),
        })
        .expect("layout")
    }

    fn cells(values: &[Option<&str>]) -> Vec<Option<String>> {
        values.iter().map(|v| v.map(str::to_owned)).collect()
    }

    /// The first `count` records of the stream, each as its cells in Debug form.
    async fn read_back<L: LogRead>(
        log: &L,
        stream: &StreamId,
        layout: &LakeLayout,
        count: usize,
    ) -> Vec<String> {
        let records = log
            .read(stream, Partition::new(0), ReadFrom::Start)
            .await
            .expect("read");
        let records = tokio::time::timeout(WAIT, records.take(count).collect::<Vec<_>>())
            .await
            .expect("records");
        records
            .into_iter()
            .map(|record| {
                let record = record.expect("record");
                let decoded = decode(layout, &record.key, record.value.as_deref());
                let Ok(Decoded::Put { cells, .. }) = decoded else {
                    panic!("not a put: {decoded:?}");
                };
                put_text(cells.into_iter().map(|c| (c.column.get(), c.value)))
            })
            .collect()
    }

    fn put_text(cells: impl IntoIterator<Item = (u32, Value)>) -> String {
        format!("{:?}", cells.into_iter().collect::<Vec<_>>())
    }

    fn start<L: SavedRows>(
        log: &Arc<L>,
        stream: &StreamId,
        layout: &LakeLayout,
    ) -> (
        CancellationToken,
        tokio::task::JoinHandle<Result<(), LakeStop>>,
    ) {
        let cancel = CancellationToken::new();
        let moving = run_mover(
            Arc::clone(log),
            TABLE,
            stream.clone(),
            layout.clone(),
            cancel.clone(),
        );
        (cancel, tokio::spawn(moving))
    }

    fn waiting(log: &MemLog) -> usize {
        let left = log.saved_left();
        left.iter().filter(|(_, refused)| refused.is_none()).count()
    }

    #[tokio::test(start_paused = true)]
    async fn p1313_the_mover_moves_rows_in_order_and_keeps_the_ones_it_cannot_encode() {
        let layout = layout_of(
            &[
                (LakeType::Bigint, false, 1),
                (LakeType::Text, false, 1),
                (LakeType::Boolean, true, 1),
            ],
            &[1],
        );
        let log = Arc::new(MemLog::new(1));
        let stream = log.create_stream("s");
        log.save_row(TABLE, cells(&[Some("1"), Some("a"), Some("t")]));
        let unparsed = log.save_row(TABLE, cells(&[Some("2"), Some("b"), Some("secret")]));
        let no_key = log.save_row(TABLE, cells(&[None, Some("c"), None]));
        let no_text = log.save_row(TABLE, cells(&[Some("3")]));
        // Saved before the third column was there.
        log.save_row(TABLE, cells(&[Some("4"), Some("d")]));
        // The first try is not stored: the rows stay and move on the next round.
        log.inject(Fault::Unavailable);

        let (cancel, mover) = start(&log, &stream, &layout);
        tokio::time::timeout(WAIT, async {
            while waiting(&log) > 0 {
                tokio::time::sleep(IDLE).await;
            }
        })
        .await
        .expect("moved");
        cancel.cancel();
        mover.await.expect("mover").expect("no stop");

        let reason = |id, text: &str| (id, Some(text.to_owned()));
        assert_eq!(
            log.saved_left(),
            [
                reason(unparsed, "column 3 does not parse"),
                reason(no_key, "key column 1 is absent"),
                reason(no_text, "column 2 is required"),
            ]
        );
        let text = |s: &str| Value::Text(s.to_owned());
        assert_eq!(
            read_back(&*log, &stream, &layout, 2).await,
            [
                put_text([
                    (1, Value::Bigint(1)),
                    (2, text("a")),
                    (3, Value::Boolean(true))
                ]),
                put_text([(1, Value::Bigint(4)), (2, text("d"))]),
            ]
        );
        assert_eq!(
            log.end_positions(&stream).await.expect("end")[0]
                .1
                .ordinal(),
            &2_u64.to_be_bytes()
        );
        assert!(stair_metrics::encode().contains("stair_lake_saved_rows_refused_total"));
    }

    #[tokio::test(start_paused = true)]
    async fn p1313_a_row_with_more_cells_than_the_layout_stops_the_mover_and_waits() {
        let layout = layout_of(&[(LakeType::Bigint, false, 1)], &[1]);
        let log = Arc::new(MemLog::new(1));
        let stream = log.create_stream("s");
        log.save_row(TABLE, cells(&[Some("1"), None]));

        let (_cancel, mover) = start(&log, &stream, &layout);
        let stopped = tokio::time::timeout(WAIT, mover).await.expect("stops");

        assert!(
            matches!(
                stopped.expect("mover"),
                Err(LakeStop::Permanent {
                    cause: LakeCause::NewerRevision,
                    ..
                })
            ),
            "newer revision"
        );
        assert_eq!(waiting(&log), 1);
    }

    mod live {
        use std::num::NonZeroU32;

        use opendal::Operator;
        use stair_bridge::app_login::{AppLogin, LakeKeyColumn, render_lake_inserts};
        use stair_bridge::provision::{ColumnDdl, OrgRoles, render_meta, render_org_database};
        use stair_bridge::{
            ColumnName, LogicalType, ObjectName, OrgId, PgConfig, PgLog, PgLogConfig, PgLogFaults,
            PgProvision, S3Storage, Secret,
        };
        use stair_log::{LogProvision, StreamSpec};
        use tokio_postgres::{Client, NoTls};

        use super::*;

        /// One disposable project database with a view that saves rows as a Lake view does.
        struct Project {
            url: String,
            database: String,
            login: AppLogin,
            roles: OrgRoles,
            owner: Client,
        }

        async fn client_for(url: &str, database: Option<&str>) -> Client {
            let mut config: tokio_postgres::Config = url.parse().expect("SERVING_POSTGRES_URL");
            if let Some(database) = database {
                config.dbname(database);
            }
            let (client, connection) = config.connect(NoTls).await.expect("connect");
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
        }

        impl Project {
            async fn create(tag: &str) -> Self {
                let url = std::env::var("SERVING_POSTGRES_URL")
                    .expect("blocked: the operator must set SERVING_POSTGRES_URL");
                let admin = client_for(&url, None).await;
                let database = format!("p1313_mover_{}_{tag}", std::process::id());
                let owner: String = admin
                    .query_one("SELECT current_user::text", &[])
                    .await
                    .expect("owner")
                    .get(0);
                let roles = OrgRoles {
                    owner,
                    writer: format!("{database}_writer"),
                    table_api: format!("{database}_api"),
                };
                let login = AppLogin::of(&OrgId::new(database.as_str()));
                admin
                    .batch_execute(render_org_database(&database).expect("ddl").sql())
                    .await
                    .expect("create database");
                admin
                    .batch_execute(&format!(
                        "CREATE ROLE \"{}\" LOGIN PASSWORD 'p1313'; CREATE ROLE \"{}\"; \
                         CREATE ROLE \"{}\"",
                        roles.writer,
                        roles.table_api,
                        login.role()
                    ))
                    .await
                    .expect("roles");
                let db = client_for(&url, Some(&database)).await;
                for statement in render_meta(&roles).expect("meta") {
                    db.batch_execute(statement.sql()).await.expect("meta DDL");
                }
                db.batch_execute("CREATE SCHEMA stair_link")
                    .await
                    .expect("schema");
                Self {
                    url,
                    database,
                    login,
                    roles,
                    owner: db,
                }
            }

            /// The view `events` over `columns`, `(name, SQL type, type)`, with its trigger. A
            /// repeat adds the columns that are new.
            async fn lake_view(&self, columns: &[(&str, &str, LogicalType)], key: &[&str]) {
                let mut sql =
                    "BEGIN; CREATE TABLE IF NOT EXISTS stair_link.events_rows ();".to_owned();
                for (name, sql_type, _) in columns {
                    sql += &format!(
                        "ALTER TABLE stair_link.events_rows \
                         ADD COLUMN IF NOT EXISTS {name} {sql_type};"
                    );
                }
                sql += "CREATE OR REPLACE VIEW public.events AS \
                        SELECT * FROM stair_link.events_rows;";
                let ddl: Vec<_> = columns
                    .iter()
                    .map(|&(name, _, ty)| ColumnDdl {
                        name: ColumnName::new(name),
                        ty,
                        nullable: !key.contains(&name),
                    })
                    .collect();
                let key: Vec<_> = (1..)
                    .zip(key)
                    .map(|(column_id, name)| LakeKeyColumn {
                        name: ColumnName::new(*name),
                        column_id,
                    })
                    .collect();
                let label = ObjectName::new("events");
                for statement in
                    render_lake_inserts(&self.login, &label, TABLE, &ddl, &key).expect("trigger")
                {
                    sql += statement.sql();
                    sql += ";";
                }
                sql += "COMMIT";
                self.owner.batch_execute(&sql).await.expect("view");
            }

            /// A log as the materializer opens it: the writer role, payloads in the object store.
            async fn log(&self) -> (Arc<PgLog>, StreamId) {
                let base = PgConfig::from_url(&self.url).expect("url");
                let writer = PgConfig::new(
                    base.host.as_str(),
                    base.port,
                    self.roles.writer.as_str(),
                    Secret::new("p1313".to_owned()),
                    self.database.as_str(),
                );
                let config = PgLogConfig {
                    database: writer,
                    bucket: "bucket".to_owned(),
                    prefix: "log".to_owned(),
                    objects: S3Storage {
                        region: None,
                        endpoint: None,
                        path_style: false,
                        credentials: None,
                    },
                    inline_max_bytes: 4096,
                    inline_cap_bytes: 1024 * 1024,
                };
                let memory = Operator::new(opendal::services::Memory::default()).expect("memory");
                let log = PgLog::connect_with(config, memory, PgLogFaults::default())
                    .await
                    .expect("PgLog");
                let mut owner = base;
                owner.database.clone_from(&self.database);
                let stream = StreamId::new("lake.events");
                let spec = StreamSpec {
                    partitions: NonZeroU32::MIN,
                    max_record_bytes: NonZeroU32::MIN,
                };
                PgProvision::new(owner)
                    .ensure(&stream, &spec)
                    .await
                    .expect("stream");
                (Arc::new(log), stream)
            }

            async fn saved(&self) -> i64 {
                self.owner
                    .query_one(
                        "SELECT count(*) FROM stair_meta.saved_row WHERE refused IS NULL",
                        &[],
                    )
                    .await
                    .expect("count")
                    .get(0)
            }

            /// Runs the mover until no row waits.
            async fn move_all(&self, log: &Arc<PgLog>, stream: &StreamId, layout: &LakeLayout) {
                let (cancel, mover) = start(log, stream, layout);
                tokio::time::timeout(WAIT, async {
                    while self.saved().await > 0 {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .expect("moved");
                cancel.cancel();
                mover.await.expect("mover").expect("no stop");
                let refused: i64 = self
                    .owner
                    .query_one("SELECT count(*) FROM stair_meta.saved_row", &[])
                    .await
                    .expect("refused")
                    .get(0);
                assert_eq!(refused, 0, "a saved row was refused");
            }

            async fn teardown(self) {
                let admin = client_for(&self.url, None).await;
                drop(self.owner);
                let _ = admin
                    .batch_execute(&format!("DROP DATABASE \"{}\" WITH (FORCE)", self.database))
                    .await;
                let _ = admin
                    .batch_execute(&format!(
                        "DROP ROLE \"{}\", \"{}\", \"{}\"",
                        self.roles.writer,
                        self.roles.table_api,
                        self.login.role()
                    ))
                    .await;
            }
        }

        #[tokio::test]
        #[ignore = "requires SERVING_POSTGRES_URL"]
        async fn p1313_edge_values_written_through_the_view_read_back_from_the_record() {
            use LogicalType as T;
            let columns = [
                ("k_a", "text", T::Text),
                ("k_b", "varchar", T::Varchar),
                ("k_c", "text", T::Text),
                ("i", "integer", T::Integer),
                ("big", "bigint", T::BigInt),
                ("f", "double precision", T::DoublePrecision),
                ("b", "boolean", T::Boolean),
                ("ts", "timestamp", T::Timestamp),
                ("tz", "timestamptz", T::Timestamptz),
                ("raw", "bytea", T::Bytea),
                ("note", "text", T::Text),
            ];
            let layout = layout_of(
                &[
                    (LakeType::Text, false, 1),
                    (LakeType::Varchar, false, 1),
                    (LakeType::Text, false, 1),
                    (LakeType::Integer, true, 1),
                    (LakeType::Bigint, true, 1),
                    (LakeType::DoublePrecision, true, 1),
                    (LakeType::Boolean, true, 1),
                    (LakeType::Timestamp, true, 1),
                    (LakeType::Timestamptz, true, 1),
                    (LakeType::Bytea, true, 1),
                    (LakeType::Text, true, 1),
                ],
                &[1, 2, 3],
            );
            let project = Project::create("edges").await;
            project.lake_view(&columns, &["k_a", "k_b", "k_c"]).await;
            // The app's own settings must not change what is saved.
            project
                .owner
                .batch_execute(
                    "SET timezone = 'America/St_Johns'; SET datestyle = 'German'; \
                     SET extra_float_digits = -15; SET bytea_output = 'escape'",
                )
                .await
                .expect("settings");
            let insert = |values: &str| format!("INSERT INTO public.events VALUES ({values})");
            let mut expected = Vec::new();
            let text = |s: &str| Value::Text(s.to_owned());
            let key = |a: &str, b: &str, c: &str| {
                vec![
                    (1, text(a)),
                    (2, Value::Varchar(b.to_owned())),
                    (3, text(c)),
                ]
            };
            let rows = [
                (
                    "'1', 'é \"q\" \\', ' ', -2147483648, -9223372036854775808, 'NaN', true, \
                     '0001-01-01 00:00:00', '0001-01-01 00:00:00+00', NULL, ''",
                    key("1", "é \"q\" \\", " "),
                    vec![
                        (4, Value::Integer(i32::MIN)),
                        (5, Value::Bigint(i64::MIN)),
                        (6, Value::DoublePrecision(f64::NAN)),
                        (7, Value::Boolean(true)),
                        (8, Value::Timestamp(TS_MIN_US)),
                        (9, Value::Timestamptz(TS_MIN_US)),
                        (11, text("")),
                    ],
                ),
                (
                    "'2', 'b', 'c', 2147483647, 9223372036854775807, 'Infinity', false, \
                     '9999-12-31 23:59:59.999999', '9999-12-31 23:59:59.999999+00', NULL, \
                     E'line\\nbreak,{}\"'",
                    key("2", "b", "c"),
                    vec![
                        (4, Value::Integer(i32::MAX)),
                        (5, Value::Bigint(i64::MAX)),
                        (6, Value::DoublePrecision(f64::INFINITY)),
                        (7, Value::Boolean(false)),
                        (8, Value::Timestamp(TS_MAX_US)),
                        (9, Value::Timestamptz(TS_MAX_US)),
                        (11, text("line\nbreak,{}\"")),
                    ],
                ),
                (
                    "'3', 'b', 'c', 0, 0, '-Infinity', NULL, '2026-12-02 10:00:00.5', \
                     '2026-12-02 10:00:00+05:30', NULL, 'NULL'",
                    key("3", "b", "c"),
                    vec![
                        (4, Value::Integer(0)),
                        (5, Value::Bigint(0)),
                        (6, Value::DoublePrecision(f64::NEG_INFINITY)),
                        (8, Value::Timestamp(1_796_205_600_500_000)),
                        (9, Value::Timestamptz(1_796_185_800_000_000)),
                        (11, text("NULL")),
                    ],
                ),
                (
                    "'4', 'b', 'c', NULL, NULL, '-0', NULL, NULL, NULL, NULL, NULL",
                    key("4", "b", "c"),
                    vec![(6, Value::DoublePrecision(-0.0))],
                ),
                (
                    "'5', 'b', 'c', NULL, NULL, '1.7976931348623157e308', NULL, NULL, NULL, \
                     NULL, NULL",
                    key("5", "b", "c"),
                    vec![(6, Value::DoublePrecision(f64::MAX))],
                ),
                (
                    "'6', 'b', 'c', NULL, NULL, '5e-324', NULL, NULL, NULL, NULL, NULL",
                    key("6", "b", "c"),
                    vec![(6, Value::DoublePrecision(f64::from_bits(1)))],
                ),
            ];
            for (values, key, rest) in rows {
                project
                    .owner
                    .batch_execute(&insert(values))
                    .await
                    .expect(values);
                expected.push(put_text(key.into_iter().chain(rest)));
            }

            // A key of three long columns: 2,048 bytes in its JSON form, and one more.
            let long = |c: usize| {
                insert(&format!(
                    "repeat('a', 675), repeat('b', 675), repeat('c', {c}), NULL, NULL, NULL, \
                     NULL, NULL, NULL, NULL, NULL"
                ))
            };
            project.owner.batch_execute(&long(676)).await.expect("key");
            expected.push(put_text(key(
                &"a".repeat(675),
                &"b".repeat(675),
                &"c".repeat(676),
            )));
            let refused = project.owner.batch_execute(&long(677)).await;
            assert_eq!(
                refused.expect_err("key").code().expect("code").code(),
                "54000"
            );

            // A row at the size limit, 500,000 bytes of cells, and one above.
            let sized = |bytes: usize| {
                insert(&format!(
                    "'7', 'b', 'c', NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
                     repeat('x', {bytes})"
                ))
            };
            project
                .owner
                .batch_execute(&sized(499_997))
                .await
                .expect("limit");
            let mut at_limit = key("7", "b", "c");
            at_limit.push((11, text(&"x".repeat(499_997))));
            expected.push(put_text(at_limit));
            let refused = project.owner.batch_execute(&sized(499_998)).await;
            assert_eq!(
                refused.expect_err("row").code().expect("code").code(),
                "54000"
            );

            let (log, stream) = project.log().await;
            project.move_all(&log, &stream, &layout).await;
            assert_eq!(
                read_back(&*log, &stream, &layout, expected.len()).await,
                expected
            );
            project.teardown().await;
        }

        #[tokio::test]
        #[ignore = "requires SERVING_POSTGRES_URL"]
        async fn p1313_a_column_added_while_rows_wait_and_the_app_inserts_loses_no_row() {
            const BEFORE: i64 = 20;
            const DURING: i64 = 100;
            use LogicalType as T;
            let columns = [
                ("id", "bigint", T::BigInt),
                ("note", "text", T::Text),
                ("extra", "text", T::Text),
            ];
            let old = layout_of(
                &[(LakeType::Bigint, false, 1), (LakeType::Text, true, 1)],
                &[1],
            );
            let new = layout_of(
                &[
                    (LakeType::Bigint, false, 1),
                    (LakeType::Text, true, 1),
                    (LakeType::Text, true, 2),
                ],
                &[1],
            );
            let project = Project::create("column").await;
            project.lake_view(&columns[..2], &["id"]).await;
            let insert =
                |id: i64| format!("INSERT INTO public.events (id, note) VALUES ({id}, 'n')");
            for id in 0..BEFORE {
                project.owner.batch_execute(&insert(id)).await.expect("row");
            }
            let app = client_for(&project.url, Some(&project.database)).await;
            let inserting = tokio::spawn(async move {
                for id in BEFORE..BEFORE + DURING {
                    app.batch_execute(&insert(id)).await.expect("app insert");
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            });
            tokio::time::sleep(Duration::from_millis(50)).await;
            project.lake_view(&columns, &["id"]).await;
            inserting.await.expect("app");
            let last = BEFORE + DURING;
            project
                .owner
                .batch_execute(&format!(
                    "INSERT INTO public.events VALUES ({last}, 'n', 'e')"
                ))
                .await
                .expect("new column");

            // The task with the old layout stops, and every row waits or is in the log once.
            let (log, stream) = project.log().await;
            let (_cancel, mover) = start(&log, &stream, &old);
            let stopped = tokio::time::timeout(WAIT, mover).await.expect("stops");
            assert!(
                matches!(
                    stopped.expect("mover"),
                    Err(LakeStop::Permanent {
                        cause: LakeCause::NewerRevision,
                        ..
                    })
                ),
                "newer revision"
            );
            project.move_all(&log, &stream, &new).await;

            let total = usize::try_from(last + 1).expect("count");
            let text = |s: &str| Value::Text(s.to_owned());
            let mut expected: Vec<_> = (0..last)
                .map(|id| put_text([(1, Value::Bigint(id)), (2, text("n"))]))
                .collect();
            expected.push(put_text([
                (1, Value::Bigint(last)),
                (2, text("n")),
                (3, text("e")),
            ]));
            assert_eq!(read_back(&*log, &stream, &new, total).await, expected);
            assert_eq!(
                log.end_positions(&stream).await.expect("end")[0]
                    .1
                    .ordinal(),
                &u64::try_from(total).expect("count").to_be_bytes()
            );
            project.teardown().await;
        }
    }
}
