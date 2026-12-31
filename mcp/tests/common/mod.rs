// SPDX-License-Identifier: Apache-2.0
//! A recording fake of the Table API, and a real `rmcp` client wired to `Server` over an in-memory pipe.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, Request, Response};
use rmcp::model::{CallToolRequestParams, CallToolResult};
use rmcp::service::{RunningService, ServiceError};
use rmcp::{RoleClient, ServiceExt};
use serde_json::Value;
use stair_mcp::{Server, config};

pub struct Recorded {
    pub method: String,
    pub path: String,
    pub query: Option<String>,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
}

impl Recorded {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
}

pub struct Canned {
    pub status: u16,
    pub headers: Vec<(&'static str, String)>,
    pub body: String,
}

pub fn canned(status: u16, body: &str) -> Canned {
    Canned {
        status,
        headers: Vec::new(),
        body: body.to_owned(),
    }
}

/// Content type and body of a reply sent without `Content-Length`.
type Streamed = (String, Vec<u8>);

#[derive(Clone, Default)]
struct State {
    requests: Arc<Mutex<Vec<Recorded>>>,
    replies: Arc<Mutex<HashMap<String, Canned>>>,
    streamed: Arc<Mutex<HashMap<String, Streamed>>>,
}

pub struct Fake {
    pub addr: std::net::SocketAddr,
    state: State,
}

impl Fake {
    pub async fn start() -> Fake {
        let state = State::default();
        let app = Router::new().fallback(handle).with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        Fake { addr, state }
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Answer `path` (no query) with `reply`; every other path answers 200 `{}`.
    pub fn reply(&self, path: &str, reply: Canned) {
        self.state
            .replies
            .lock()
            .unwrap()
            .insert(path.to_owned(), reply);
    }

    /// Answer `path` with 200 and `body` in one-byte chunks, so the reply has no `Content-Length`.
    pub fn stream(&self, path: &str, content_type: &str, body: &[u8]) {
        self.state
            .streamed
            .lock()
            .unwrap()
            .insert(path.to_owned(), (content_type.to_owned(), body.to_vec()));
    }

    pub fn requests(&self) -> std::sync::MutexGuard<'_, Vec<Recorded>> {
        self.state.requests.lock().unwrap()
    }

    pub fn count(&self) -> usize {
        self.requests().len()
    }
}

async fn handle(
    axum::extract::State(state): axum::extract::State<State>,
    request: Request<Body>,
) -> Response<Body> {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, 1 << 20).await.unwrap().to_vec();
    let path = parts.uri.path().to_owned();
    let refuse_null = path.ends_with("/statements")
        && serde_json::from_slice::<Value>(&body).is_ok_and(|v| {
            v["parameters"].is_null() && v.get("parameters").is_some()
                || v.get("row_limit").is_some_and(Value::is_null)
        });
    state.requests.lock().unwrap().push(Recorded {
        method: parts.method.to_string(),
        path: path.clone(),
        query: parts.uri.query().map(str::to_owned),
        headers: parts.headers,
        body,
    });
    if refuse_null {
        return Response::builder()
            .status(400)
            .body(Body::from("{}"))
            .unwrap();
    }
    if let Some((content_type, body)) = state.streamed.lock().unwrap().get(&path) {
        let chunks: Vec<_> = body
            .iter()
            .map(|b| Ok::<_, std::io::Error>(vec![*b]))
            .collect();
        return Response::builder()
            .header("content-type", content_type)
            .body(Body::from_stream(futures::stream::iter(chunks)))
            .unwrap();
    }
    let replies = state.replies.lock().unwrap();
    let Some(reply) = replies.get(&path) else {
        return Response::new(Body::from("{}"));
    };
    let mut response = Response::builder().status(reply.status);
    for (name, value) in &reply.headers {
        response = response.header(*name, value);
    }
    response.body(Body::from(reply.body.clone())).unwrap()
}

pub type Client = RunningService<RoleClient, ()>;

pub const TOKEN: &str = "tok-test";

/// A real client over a duplex pipe to a `Server` built from `args`, pointed at `base_url`.
pub async fn connect(base_url: &str, args: &[&str]) -> RunningService<RoleClient, ()> {
    let base_url = base_url.to_owned();
    let env = move |name: &str| match name {
        "STAIR_URL" => Some(base_url.clone()),
        "STAIR_TOKEN" => Some(TOKEN.to_owned()),
        _ => None,
    };
    let args: Vec<String> = args.iter().map(|a| (*a).to_owned()).collect();
    let server = Server::new(&config::parse(&args, &env).unwrap());
    let (client_end, server_end) = tokio::io::duplex(1 << 16);
    tokio::spawn(async move {
        if let Ok(running) = server.serve(server_end).await {
            let _ = running.waiting().await;
        }
    });
    ().serve(client_end).await.unwrap()
}

pub async fn call(
    client: &RunningService<RoleClient, ()>,
    name: &'static str,
    args: Value,
) -> Result<CallToolResult, ServiceError> {
    let params = CallToolRequestParams::new(name).with_arguments(args.as_object().unwrap().clone());
    client.call_tool(params).await
}

pub fn text(result: &CallToolResult) -> String {
    result.content[0]
        .as_text()
        .expect("text block")
        .text
        .clone()
}
