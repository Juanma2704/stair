// SPDX-License-Identifier: Apache-2.0
//! Q6 / Q7: Flight SQL mount without `run_with_factory` or membership.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use arrow_flight::sql::client::FlightSqlServiceClient;
use futures::TryStreamExt;
use stair_batch::MemQueryEngine;
use stair_bridge::SecretSource;
use stair_control::{Credential, CredentialClient};
use stair_flight::{AllowAll, AuthzError};
use stair_rt::CancellationToken;
use stair_worker::serve::spawn;
use stair_worker::{QueryConfig, QueryMount};
use tokio::net::{TcpListener, TcpStream};
use tonic::transport::Channel;

fn acme_engine() -> Arc<MemQueryEngine> {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
    let array = Arc::new(Int32Array::from(vec![1, 2]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).expect("batch");
    let mut orgs = BTreeMap::new();
    orgs.insert("acme".to_owned(), (schema, vec![batch]));
    Arc::new(MemQueryEngine::new(orgs))
}

async fn connect(addr: SocketAddr) -> FlightSqlServiceClient<Channel> {
    let url = format!("http://{addr}");
    let mut last = None;
    for _ in 0..50 {
        match Channel::from_shared(url.clone())
            .expect("uri")
            .connect()
            .await
        {
            Ok(channel) => return FlightSqlServiceClient::new(channel),
            Err(err) => {
                last = Some(err);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    panic!("dial {addr}: {last:?}");
}

#[tokio::test]
async fn q6_spawn_execute_do_get_then_cancel_closes_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let shutdown = CancellationToken::new();
    let task = spawn(listener, acme_engine(), Arc::new(AllowAll), &shutdown);

    let mut client = connect(addr).await;
    client.set_header("stair-org", "acme");
    let info = client
        .execute("SELECT n FROM t".to_owned(), None)
        .await
        .expect("execute");
    let ticket = info.endpoint[0].ticket.clone().expect("ticket");
    let stream = client.do_get(ticket).await.expect("do_get");
    let batches: Vec<RecordBatch> = stream.try_collect().await.expect("collect");
    let mut rows = Vec::new();
    for batch in &batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("i32");
        rows.extend(col.iter().map(|v| v.expect("non-null")));
    }
    assert_eq!(rows, vec![1, 2]);

    task.shutdown().await.expect("shutdown");
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "query socket still accepts after cancel"
    );
}

#[tokio::test]
async fn q7_from_config_authorizer_denies_missing_and_wrong_token() {
    let dir = std::env::temp_dir().join(format!(
        "stair-p53-q7-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time")
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("mkdir");
    let secrets = SecretSource::with_root(&dir);

    let config = QueryConfig {
        listen: "127.0.0.1:0".parse().expect("addr"),
        concurrency: NonZeroUsize::new(2).expect("concurrency"),
        mem_bytes: 64 * 1024 * 1024,
        max_rows: 1_000_000,
        timeout: stair_batch::DEFAULT_STATEMENT_TIMEOUT,
    };
    // The authorizer under test never reaches the controller; the channel is never dialed, so the
    // token hashes stay empty and every presented token is refused.
    let channel = Channel::from_static("http://127.0.0.1:1").connect_lazy();
    let credentials = CredentialClient::new(channel.clone(), Credential::new("boot".to_owned()));
    let mount = QueryMount::from_config(&config, channel, &credentials, &secrets);

    let missing = mount.authorizer.authorize("acme", None).await;
    assert!(
        matches!(missing, Err(AuthzError::Unauthenticated)),
        "{missing:?}"
    );
    let wrong = mount
        .authorizer
        .authorize("acme", Some("Bearer wrong"))
        .await;
    assert!(
        matches!(wrong, Err(AuthzError::PermissionDenied)),
        "{wrong:?}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
