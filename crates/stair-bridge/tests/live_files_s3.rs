// SPDX-License-Identifier: Apache-2.0
//! Phase 15 PB-1 spike: what an `aws-sdk-s3` presigned PUT signs, and whether a store enforces it.
//!
//! Needs a disposable S3-compatible store and ambient credentials, for example LocalStack with
//! signature validation on:
//!
//! ```text
//! docker run -d -p 4566:4566 -e SERVICES=s3 -e S3_SKIP_SIGNATURE_VALIDATION=0 localstack/localstack:3.8
//! AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
//!   FILES_S3_TEST_ENDPOINT=http://localhost:4566 \
//!   cargo test -p stair-bridge --features s3 --test live_files_s3 -- --ignored --nocapture
//! ```
//!
//! `curl` sends the signed requests so the test checks what a client outside this process sees.

#![cfg(feature = "s3")]

use std::process::Command;
use std::time::Duration;

use stair_bridge::{FilesS3Config, Presigned, S3Blobs};

const BUCKET: &str = "stair-files-spike";

/// `(status, body)` of a `curl` with `method`, the signed headers and `body`.
fn curl(method: &str, signed: &Presigned, body: &[u8], extra: &[(&str, &str)]) -> (u16, String) {
    let dir = std::env::temp_dir().join(format!("files_s3_{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    let payload = dir.join("body");
    std::fs::write(&payload, body).expect("body");
    let mut command = Command::new("curl");
    command.args(["-s", "-o", "-", "-w", "\n%{http_code}", "-X", method]);
    for (name, value) in signed
        .headers
        .iter()
        .map(|(n, v)| (n.as_str(), v.as_str()))
        .chain(extra.iter().copied())
    {
        command.args(["-H", &format!("{name}: {value}")]);
    }
    if method == "PUT" {
        command
            .arg("--data-binary")
            .arg(format!("@{}", payload.display()));
    }
    let out = command.arg(&signed.url).output().expect("curl");
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    let (body, status) = text.rsplit_once('\n').expect("status line");
    (status.trim().parse().expect("status"), body.to_owned())
}

#[tokio::test]
#[ignore = "requires an S3-compatible store and credentials"]
async fn presigned_put_signs_length_and_if_none_match() {
    let endpoint =
        std::env::var("FILES_S3_TEST_ENDPOINT").expect("blocked: FILES_S3_TEST_ENDPOINT");
    let config = FilesS3Config {
        bucket: BUCKET.to_owned(),
        region: Some("us-east-1".to_owned()),
        endpoint: Some(endpoint.clone()),
        path_style: true,
    };
    let blobs = S3Blobs::connect(&config).await.expect("connect");
    // Create the bucket with the SDK's own client path through a presigned-free helper.
    let create = Command::new("curl")
        .args([
            "-s",
            "-o",
            "/dev/null",
            "-w",
            "%{http_code}",
            "-X",
            "PUT",
            &format!("{endpoint}/{BUCKET}"),
        ])
        .output()
        .expect("curl");
    println!(
        "create bucket (unsigned, LocalStack only): {}",
        String::from_utf8_lossy(&create.stdout)
    );

    let key = format!("orgs/acme/blobs/{}", std::process::id());
    assert_eq!(blobs.head(&key).await.expect("head"), None, "404 is None");

    let put = blobs
        .presign_put(&key, 5, Duration::from_secs(60))
        .await
        .expect("presign put");
    println!("PUT url: {}", put.url);
    println!("PUT headers the client must send: {:?}", put.headers);
    let query_has = |name: &str| put.url.to_ascii_lowercase().contains(name);
    println!(
        "signed headers in the query: content-length={}, if-none-match={}",
        query_has("content-length"),
        query_has("if-none-match")
    );

    // The right body lands.
    let (ok, body) = curl("PUT", &put, b"12345", &[]);
    println!("PUT with 5 bytes: HTTP {ok} {body}");
    assert_eq!(ok, 200);
    assert_eq!(blobs.head(&key).await.expect("head"), Some(5));

    // A second PUT of the same key under `If-None-Match: *` must lose (B-2).
    let again = blobs
        .presign_put(&key, 5, Duration::from_secs(60))
        .await
        .expect("presign put");
    let (second, _) = curl("PUT", &again, b"abcde", &[]);
    println!("second PUT of an existing key under If-None-Match: *: HTTP {second}");
    assert_eq!(
        second, 412,
        "the store must refuse a second PUT under If-None-Match: *"
    );

    // A body of another length on a fresh key (B-2). AWS S3 refuses it; a store that does not is
    // the D7 fallback case, which the download HEAD size check bounds. Set
    // `FILES_S3_EXPECT_LENGTH_REFUSAL=1` to require the refusal.
    let other = format!("{key}-length");
    let sized = blobs
        .presign_put(&other, 5, Duration::from_secs(60))
        .await
        .expect("presign put");
    let (wrong, _) = curl("PUT", &sized, b"123456", &[]);
    println!("PUT of 6 bytes against a signed length of 5: HTTP {wrong}");
    if std::env::var("FILES_S3_EXPECT_LENGTH_REFUSAL").is_ok() {
        assert_eq!(wrong, 403, "the store must refuse a body of another length");
    }

    let get = blobs
        .presign_get(&key, Duration::from_secs(60))
        .await
        .expect("presign get");
    println!("GET headers: {:?}", get.headers);
    let (status, body) = curl("GET", &get, b"", &[]);
    println!("GET: HTTP {status} {body}");
    assert_eq!((status, body.as_str()), (200, "12345"));
}
