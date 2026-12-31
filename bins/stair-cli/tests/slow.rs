// SPDX-License-Identifier: Apache-2.0
//! The real binary against a server that answers after the first progress tick. It takes over
//! 30 s: the tick period is fixed, and only the binary wires the real stderr.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn p1311_a_command_longer_than_the_progress_period_ends() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        assert!(socket.read(&mut [0; 4096]).unwrap() > 0);
        thread::sleep(Duration::from_secs(31));
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 2\r\n\r\n[]")
            .unwrap();
    });
    let mut child = Command::new(env!("CARGO_BIN_EXE_stair"))
        .args(["deploy-key", "list", "--org", "acme"])
        .env("STAIR_URL", url)
        .env("STAIR_TOKEN", "t")
        .env("STAIR_CONFIG_DIR", env!("CARGO_TARGET_TMPDIR"))
        .env_remove("STAIR_PROFILE")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let give_up = Instant::now() + Duration::from_secs(60);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > give_up {
            child.kill().unwrap();
            panic!("stair hung after the server answered");
        }
        thread::sleep(Duration::from_millis(100));
    }
    let out = child.wait_with_output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(stderr.contains("waiting on GET"), "{stderr}");
}
