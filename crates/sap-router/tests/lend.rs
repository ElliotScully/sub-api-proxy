//! End to end through a local fake of Andy's lend edge: two fake SAP servers that can
//! run out of accounts, the router, and an edge that checks what it is sent. Nothing
//! here reaches the network or reads real credentials.

use std::{
    convert::Infallible,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU16, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use http::{HeaderMap, Request, Response};
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::body::{Frame, Incoming};
use hyper_util::rt::TokioIo;
use sap_router::config::{AndyLend, Config, Server};
use tokio::{
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Body = UnsyncBoxBody<Bytes, Error>;
fn full(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into()).map_err(|never| match never {}).boxed_unsync()
}

const TOKEN: &str = "andy_lend_TESTtokenTESTtokenTESTtokenTESTtokenTESTtok";
const LOCAL_429: &str = r#"{"type":"error","error":{"type":"rate_limit_error","message":"No eligible account can serve this request"},"retry_at":null}"#;
const SSE: [&str; 3] = [
    "event: message_start\ndata: {\"type\":\"message_start\"}\n\n",
    "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"pong\"}}\n\n",
    "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
];

#[derive(Clone, Debug)]
struct Seen {
    method: String,
    uri: String,
    headers: HeaderMap,
    body: Bytes,
}

type Handler = Arc<dyn Fn(&Seen) -> Response<Body> + Send + Sync>;

struct Fake {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    task: JoinHandle<()>,
}
impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Fake {
    async fn start(handler: impl Fn(&Seen) -> Response<Body> + Send + Sync + 'static) -> Self {
        let handler: Handler = Arc::new(handler);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = seen.clone();
        let task = tokio::spawn(async move {
            let mut children = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (stream, _) = accepted.unwrap();
                        let (handler, record) = (handler.clone(), record.clone());
                        children.spawn(async move {
                            let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                                let (handler, record) = (handler.clone(), record.clone());
                                async move { Ok::<_, Infallible>(respond(handler, record, request).await) }
                            });
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service).await;
                        });
                    }
                    _ = children.join_next(), if !children.is_empty() => {},
                }
            }
        });
        Self { url, seen, task }
    }
    fn hits(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

async fn respond(handler: Handler, record: Arc<Mutex<Vec<Seen>>>, request: Request<Incoming>) -> Response<Body> {
    if request.uri().path() == "/sap/health" {
        return Response::new(full(
            serde_json::json!({
                "node":"fake", "role":"primary", "state":"serving", "version":"test",
                "now":"2026-12-19T00:00:00Z", "started_at":"2026-12-19T00:00:00Z",
                "upstream":{"claude":true,"codex":true}, "open_streams":0, "sync":{}
            })
            .to_string(),
        ));
    }
    let (parts, body) = request.into_parts();
    let seen = Seen {
        method: parts.method.to_string(),
        uri: parts.uri.to_string(),
        headers: parts.headers,
        body: body.collect().await.unwrap().to_bytes(),
    };
    record.lock().unwrap().push(seen.clone());
    handler(&seen)
}

/// A local SAP server that answers 429 while its accounts are exhausted.
async fn local_server(exhausted: Arc<AtomicBool>) -> Fake {
    Fake::start(move |seen| {
        if exhausted.load(Ordering::SeqCst) {
            Response::builder()
                .status(429)
                .header("content-type", "application/json")
                .body(full(LOCAL_429))
                .unwrap()
        } else {
            Response::builder()
                .header("x-served-by", "local")
                .body(full(seen.body.clone()))
                .unwrap()
        }
    })
    .await
}

/// The fake edge: streams SSE slowly, or answers with `status` when it is set.
async fn edge(status: Arc<AtomicU16>) -> Fake {
    Fake::start(move |_| match status.load(Ordering::SeqCst) {
        0 => {
            let frames = futures_util::stream::iter(SSE).then(|chunk| async move {
                sleep(Duration::from_millis(20)).await;
                Ok::<_, Error>(Frame::data(Bytes::from_static(chunk.as_bytes())))
            });
            Response::builder()
                .header("content-type", "text/event-stream")
                .header("x-served-by", "edge")
                .body(StreamBody::new(frames).boxed_unsync())
                .unwrap()
        }
        429 => Response::builder()
            .status(429)
            .header("retry-after", "300")
            .header("content-type", "application/json")
            .body(full(r#"{"type":"error","error":{"type":"rate_limit_error","message":"Andy's Claude pool is fully parked"}}"#))
            .unwrap(),
        other => Response::builder().status(other).body(full("{}")).unwrap(),
    })
    .await
}

use futures_util::StreamExt;

fn credentials_file(edge: &Fake) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "sap-router-lend-{}-{}",
        std::process::id(),
        edge.url.rsplit(':').next().unwrap()
    ));
    std::fs::write(
        &path,
        format!(
            "export ANTHROPIC_BASE_URL='{}/claude'\nexport ANTHROPIC_AUTH_TOKEN='{TOKEN}'\n\
             export ANTHROPIC_CUSTOM_HEADERS=$'CF-Access-Client-Id: bot.access\\nCF-Access-Client-Secret: bot-secret'\n",
            edge.url
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    path
}

struct Router {
    address: String,
    task: JoinHandle<()>,
}
impl Drop for Router {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Router {
    /// `credentials` enables the lend tier with that block file.
    async fn start(servers: &[&Fake], credentials: Option<PathBuf>) -> Self {
        let config = Config {
            client_auth: Some(sap_router::config::bearer("client-key").unwrap()),
            servers: servers
                .iter()
                .enumerate()
                .map(|(i, s)| Server {
                    name: format!("server{i}"),
                    base_url: s.url.clone(),
                    oauth_origins: vec![],
                })
                .collect(),
            client_host: "test-machine".into(),
            probe_interval_ms: 50,
            probe_timeout_ms: 200,
            stable_secs: 1,
            andy_lend: AndyLend {
                enabled: credentials.is_some(),
                credentials_file: credentials,
                notify: false,
                ..AndyLend::default()
            },
            ..Config::default()
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let task = tokio::spawn(async move {
            sap_router::serve(config, listener, std::future::pending())
                .await
                .unwrap();
        });
        let router = Self { address, task };
        timeout(Duration::from_secs(5), async {
            while router.status().await["preferred"] != "server0" {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        router
    }

    async fn send(&self, method: &str, path: &str, body: &'static str) -> Response<Incoming> {
        let stream = TcpStream::connect(&self.address).await.unwrap();
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(connection);
        sender
            .send_request(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header("host", &self.address)
                    // Claude Code's own subscription login; it must never reach the edge.
                    .header("authorization", "Bearer sk-ant-oat01-elliots-own-login")
                    .header("x-api-key", "elliots-key")
                    .header("anthropic-beta", "claude-code-20250219")
                    .header("x-claude-code-session-id", "0d4f2d6e-6f0c-4f6b-9a39-1f1f2f3f4f5f")
                    .body(full(body))
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    async fn get(&self, path: &str) -> Bytes {
        self.send("GET", path, "")
            .await
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
    }

    async fn status(&self) -> serde_json::Value {
        serde_json::from_slice(&self.get("/sap/router/status").await).unwrap()
    }
}

const MESSAGE: &str = r#"{"model":"claude-opus-4-5","stream":true,"messages":[{"role":"user","content":"ping"}]}"#;

#[tokio::test]
async fn falls_back_after_every_local_server_and_returns_when_one_recovers() {
    timeout(Duration::from_secs(10), async {
        let exhausted = Arc::new(AtomicBool::new(false));
        let primary = local_server(exhausted.clone()).await;
        let backup = local_server(exhausted.clone()).await;
        let edge = edge(Arc::new(AtomicU16::new(0))).await;
        let router = Router::start(&[&primary, &backup], Some(credentials_file(&edge))).await;

        // Local accounts available: the edge is never called.
        let response = router.send("POST", "/v1/messages?beta=true", MESSAGE).await;
        assert_eq!(response.headers()["x-served-by"], "local");
        assert_eq!(router.status().await["claude"]["serving"], "local");

        // Every account spent: both local servers are asked, then the edge serves.
        exhausted.store(true, Ordering::SeqCst);
        let response = router.send("POST", "/v1/messages?beta=true", MESSAGE).await;
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["x-served-by"], "edge");
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        let mut body = response.into_body();
        for expected in SSE {
            let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(
                frame,
                expected.as_bytes(),
                "SSE frames pass through one by one, unchanged"
            );
        }
        assert!(body.frame().await.is_none());
        assert_eq!(primary.hits().len(), 2);
        assert_eq!(backup.hits().len(), 1, "the backup server is asked before the edge");

        let hits = edge.hits();
        assert_eq!(hits.len(), 1);
        let lent = &hits[0];
        assert_eq!(lent.method, "POST");
        assert_eq!(lent.uri, "/claude/v1/messages?beta=true");
        assert_eq!(lent.body, MESSAGE.as_bytes(), "model and body pass through unchanged");
        assert_eq!(lent.headers["authorization"], format!("Bearer {TOKEN}").as_str());
        assert_eq!(lent.headers.get_all("authorization").iter().count(), 1);
        assert_eq!(lent.headers["cf-access-client-id"], "bot.access");
        assert_eq!(lent.headers["cf-access-client-secret"], "bot-secret");
        assert_eq!(lent.headers["anthropic-beta"], "claude-code-20250219");
        assert_eq!(
            lent.headers["x-claude-code-session-id"],
            "0d4f2d6e-6f0c-4f6b-9a39-1f1f2f3f4f5f"
        );
        assert!(!lent.headers.contains_key("x-api-key"));
        assert!(!lent.headers.contains_key("x-sap-client-host"));
        // Local servers get the client key, never the lend token.
        assert_eq!(backup.hits()[0].headers["authorization"], "Bearer client-key");

        let status = router.status().await;
        assert_eq!(status["claude"]["serving"], "andy-lend");
        assert_eq!(status["claude"]["andy_lend"]["served"], 1);
        assert_eq!(status["claude"]["andy_lend"]["requests_last_minute"], 1);
        let line = String::from_utf8(router.get("/sap/router/tier").await.to_vec()).unwrap();
        assert!(line.starts_with("claude: andy-lend since "), "{line}");

        // count_tokens takes the same path.
        let response = router.send("POST", "/v1/messages/count_tokens", "{}").await;
        assert_eq!(response.headers()["x-served-by"], "edge");
        assert_eq!(edge.hits()[1].uri, "/claude/v1/messages/count_tokens");

        // Other Claude paths and methods never go to the edge.
        assert_eq!(router.send("POST", "/v1/messages/batches", "{}").await.status(), 429);
        assert_eq!(router.send("GET", "/v1/messages", "").await.status(), 429);
        assert_eq!(edge.hits().len(), 2);

        // One account recovers: the very next request is local again.
        exhausted.store(false, Ordering::SeqCst);
        let response = router.send("POST", "/v1/messages?beta=true", MESSAGE).await;
        assert_eq!(response.headers()["x-served-by"], "local");
        assert_eq!(router.status().await["claude"]["serving"], "local");
        assert_eq!(router.get("/sap/router/tier").await, "claude: local\n");
        assert_eq!(edge.hits().len(), 2);
    })
    .await
    .unwrap();
}

async fn local_answer(response: Response<Incoming>) -> (u16, Bytes) {
    let status = response.status().as_u16();
    (status, response.into_body().collect().await.unwrap().to_bytes())
}

#[tokio::test]
async fn parked_pool_is_left_alone_until_retry_after() {
    timeout(Duration::from_secs(10), async {
        let primary = local_server(Arc::new(AtomicBool::new(true))).await;
        let status = Arc::new(AtomicU16::new(429));
        let edge = edge(status.clone()).await;
        let router = Router::start(&[&primary], Some(credentials_file(&edge))).await;

        // The client gets the local exhaustion answer, not the pool's.
        let answer = local_answer(router.send("POST", "/v1/messages", MESSAGE).await).await;
        assert_eq!(answer, (429, Bytes::from_static(LOCAL_429.as_bytes())));
        assert_eq!(edge.hits().len(), 1);
        let status_json = router.status().await;
        assert!(status_json["claude"]["andy_lend"]["parked_for_secs"].as_u64().unwrap() > 290);
        assert_eq!(status_json["claude"]["serving"], "local");

        // Within retry-after the edge is not called, even once the pool would serve.
        status.store(0, Ordering::SeqCst);
        let answer = local_answer(router.send("POST", "/v1/messages", MESSAGE).await).await;
        assert_eq!(answer.0, 429);
        assert_eq!(edge.hits().len(), 1);
        assert_eq!(primary.hits().len(), 2, "local is still asked first every time");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn refused_token_falls_back_to_the_local_answer_and_holds() {
    timeout(Duration::from_secs(10), async {
        let primary = local_server(Arc::new(AtomicBool::new(true))).await;
        let edge = edge(Arc::new(AtomicU16::new(403))).await;
        let router = Router::start(&[&primary], Some(credentials_file(&edge))).await;
        for _ in 0..2 {
            let answer = local_answer(router.send("POST", "/v1/messages", MESSAGE).await).await;
            assert_eq!(answer, (429, Bytes::from_static(LOCAL_429.as_bytes())));
        }
        assert_eq!(edge.hits().len(), 1, "a refused token is not retried at once");
        assert!(
            router.status().await["claude"]["andy_lend"]["refused_for_secs"]
                .as_u64()
                .is_some()
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn disabled_by_default_leaves_traffic_unchanged() {
    timeout(Duration::from_secs(10), async {
        let primary = local_server(Arc::new(AtomicBool::new(true))).await;
        let edge = edge(Arc::new(AtomicU16::new(0))).await;
        let router = Router::start(&[&primary], None).await;
        let answer = local_answer(router.send("POST", "/v1/messages", MESSAGE).await).await;
        assert_eq!(answer, (429, Bytes::from_static(LOCAL_429.as_bytes())));
        assert!(edge.hits().is_empty());
        let status = router.status().await;
        assert_eq!(status["claude"]["andy_lend"], serde_json::json!({"enabled": false}));
        assert_eq!(router.get("/sap/router/tier").await, "claude: local (andy-lend off)\n");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn missing_credentials_keep_the_local_answer() {
    timeout(Duration::from_secs(10), async {
        let primary = local_server(Arc::new(AtomicBool::new(true))).await;
        let edge = edge(Arc::new(AtomicU16::new(0))).await;
        // As when the encrypted volume holding the block is not mounted yet.
        let path = credentials_file(&edge);
        std::fs::remove_file(&path).unwrap();
        let router = Router::start(&[&primary], Some(path)).await;
        let answer = local_answer(router.send("POST", "/v1/messages", MESSAGE).await).await;
        assert_eq!(answer, (429, Bytes::from_static(LOCAL_429.as_bytes())));
        assert!(edge.hits().is_empty());
        let status = router.status().await;
        let credentials = status["claude"]["andy_lend"]["credentials"].as_str().unwrap();
        assert!(credentials.starts_with("unavailable: "), "{credentials}");
    })
    .await
    .unwrap();
}
