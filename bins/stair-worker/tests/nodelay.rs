// SPDX-License-Identifier: Apache-2.0
//! LV3: accepted sockets set `TCP_NODELAY`, so a reply is not held back by Nagle.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use arrow_flight::sql::client::FlightSqlServiceClient;
use stair_batch::MemQueryEngine;
use stair_flight::AllowAll;
use stair_rt::CancellationToken;
use stair_worker::serve::spawn;
use tokio::net::TcpListener;
use tonic::transport::Channel;

const CALLS: usize = 50;
/// A Nagle stall shows as about 40 ms per call.
const P50_LIMIT: Duration = Duration::from_millis(10);

#[tokio::test]
async fn nodelay_flight_p50() {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )
    .expect("batch");
    let engine = Arc::new(MemQueryEngine::new(BTreeMap::from([(
        "acme".to_owned(),
        (schema, vec![batch]),
    )])));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let shutdown = CancellationToken::new();
    let task = spawn(listener, engine, Arc::new(AllowAll), &shutdown);

    let channel = Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect");
    let mut client = FlightSqlServiceClient::new(channel);
    client.set_header("stair-org", "acme");

    let mut elapsed = Vec::with_capacity(CALLS);
    for _ in 0..CALLS {
        let started = Instant::now();
        client
            .execute("SELECT n FROM t".to_owned(), None)
            .await
            .expect("get_flight_info");
        elapsed.push(started.elapsed());
    }
    elapsed.sort();
    let p50 = elapsed[CALLS / 2];
    assert!(p50 < P50_LIMIT, "p50 {p50:?} over {P50_LIMIT:?}");

    task.shutdown().await.expect("shutdown");
}
