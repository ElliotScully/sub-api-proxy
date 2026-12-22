use cpa_core::config::Config;
use cpa_server::{
    Runtime,
    sap_hooks::{AttemptResult, Observation, SapCandidate, SapHooks, SapPick},
};
use sap_core::{
    ids::{AccountId, Provider},
    thread::ThreadUsage,
};
use sap_server::{Node, control::Control};
use std::future::IntoFuture;
use std::{path::PathBuf, sync::Arc};

struct Fixture {
    dir: PathBuf,
    rt: Arc<Runtime>,
    node: Arc<Node>,
    candidates: Vec<SapCandidate>,
}

#[tokio::test]
async fn dashboard_callback_relay_does_not_start_a_server_listener() {
    use sap_core::api::LoginRequest;
    let f = Fixture::new(Provider::Claude);
    // A zero main-listener port makes the legacy callback forwarder fail before
    // binding anything. Relay logins must still start, with no upstream traffic.
    let mut config = (*f.rt.config()).clone();
    config.port = 0;
    f.rt.publish_config(config);
    let management = cpa_server::management::Management::with_options(
        f.rt.clone(),
        f.dir.join("config.yaml"),
        cpa_server::management::Options {
            local_password: "fake-local".into(),
            standalone: true,
            login_base: Some("http://127.0.0.1:9".into()),
            auth_dir: Some(f.dir.join("auth")),
            ..Default::default()
        },
    );
    f.node.attach_management(&management, "fake-local".into());
    for provider in [Provider::Claude, Provider::Codex] {
        let started = f
            .node
            .start_login(LoginRequest {
                provider,
                account: None,
                callback_relay: true,
                node: None,
            })
            .await
            .unwrap();
        assert!(started.callback_relay);
        assert!(!started.login_id.is_empty());
        assert!(
            started.url.starts_with("https://claude.ai/oauth/authorize?")
                || started.url.starts_with("https://auth.openai.com/oauth/authorize?")
        );
        assert!(started.url.contains("localhost"));
        assert!(
            f.node
                .start_login(LoginRequest {
                    provider,
                    account: None,
                    callback_relay: false,
                    node: None,
                })
                .await
                .is_err()
        );
    }
    let unknown = f
        .node
        .start_login(LoginRequest {
            provider: Provider::Claude,
            account: None,
            callback_relay: true,
            node: Some(sap_core::ids::NodeId("elsewhere".into())),
        })
        .await;
    assert!(unknown.is_err_and(|e| e.message.contains("Unknown server")));
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
impl Fixture {
    fn new(provider: Provider) -> Self {
        Self::new_at(provider, "http://127.0.0.1:9")
    }
    fn new_at(provider: Provider, upstream: &str) -> Self {
        Self::with_auth(provider, upstream, false)
    }
    fn with_auth(provider: Provider, upstream: &str, oauth: bool) -> Self {
        Self::build(provider, upstream, oauth, false)
    }
    /// Codex credentials that talk to `upstream` over WebSocket, as signed-in Codex does.
    fn new_websocket(upstream: &str) -> Self {
        Self::build(Provider::Codex, upstream, false, true)
    }
    fn build(provider: Provider, upstream: &str, oauth: bool, websockets: bool) -> Self {
        let ws = if websockets { "    websockets: true\n" } else { "" };
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "sap-node-{}-{}-{}",
            std::process::id(),
            sap_core::Utc::now().timestamp_nanos_opt().unwrap(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(dir.join("auth")).unwrap();
        let mut config = Config::parse(&format!("{provider}-api-key:\n  - api-key: fake-a\n    base-url: {upstream}\n{ws}    models:\n      - name: test\n  - api-key: fake-b\n    base-url: {upstream}\n{ws}    models:\n      - name: test\n")).unwrap();
        config.auth_dir = dir.join("auth");
        let mut credentials = cpa_core::config::credentials::load(&config);
        for (i, c) in credentials.iter_mut().enumerate() {
            if oauth {
                c.attributes.remove("api_key");
                c.metadata
                    .insert("access_token".into(), serde_json::json!(format!("private-test-{i}")));
            }
            c.metadata.insert(
                if provider == Provider::Claude {
                    "account_uuid"
                } else {
                    "account_id"
                }
                .into(),
                serde_json::json!(format!("account-{i}")),
            );
        }
        let candidates = credentials
            .iter()
            .map(|c| SapCandidate {
                credential: c.id.clone(),
                provider: provider.to_string(),
                priority: 0,
            })
            .collect();
        let rt = Arc::new(cpa_server::testing::runtime(
            config,
            credentials,
            cpa_exec::Executors {
                claude: cpa_exec::claude::ClaudeExecutor::new(upstream).unwrap(),
                codex: cpa_exec::codex::CodexExecutor::default().with_alpha_base_url(upstream),
                devices: Default::default(),
                openai: Default::default(),
                google: Default::default(),
            },
        ));
        std::fs::write(
            dir.join("sap.yaml"),
            "node: local\nrole: primary\nstore_path: state.sqlite\n",
        )
        .unwrap();
        let node = sap_server::install(&rt, &dir.join("sap.yaml")).unwrap();
        Self {
            dir,
            rt,
            node,
            candidates,
        }
    }
    fn request(
        &self,
        session: &str,
        continuation: bool,
        child: bool,
        ws: bool,
    ) -> Arc<cpa_server::sap_hooks::SapRequest> {
        let mut headers = http::HeaderMap::new();
        let provider = if self.candidates[0].provider == "claude" {
            Provider::Claude
        } else {
            Provider::Codex
        };
        let path = if provider == Provider::Claude {
            headers.insert("x-claude-code-session-id", session.parse().unwrap());
            headers.insert(
                "x-claude-code-request-class",
                if child { "subagent" } else { "main" }.parse().unwrap(),
            );
            if child {
                headers.insert("x-claude-code-agent-id", "child".parse().unwrap());
            }
            "/v1/messages"
        } else {
            headers.insert("thread-id", session.parse().unwrap());
            headers.insert("session-id", session.parse().unwrap());
            "/backend-api/codex/responses"
        };
        if ws {
            headers.insert("upgrade", "websocket".parse().unwrap());
        }
        let body = if continuation {
            if provider == Provider::Claude {
                br#"{"model":"test","thread":{"type":"continue","previous_message_id":"msg_a"}}"#.as_slice()
            } else {
                br#"{"model":"test","previous_response_id":"resp_a"}"#.as_slice()
            }
        } else {
            br#"{ "model":"test", "messages":[], "input":[] }"#.as_slice()
        };
        self.node.identify(path, &headers, body).unwrap()
    }
    fn pick(&self, req: &cpa_server::sap_hooks::SapRequest) -> String {
        match self.node.select(req, &self.candidates) {
            SapPick::Credential(c) => c,
            _ => panic!("expected credential"),
        }
    }
}

#[tokio::test]
async fn node_affinity_children_usage_and_reopen() {
    let f = Fixture::new(Provider::Claude);
    let req = f.request("parent", false, false, false);
    let credential = f.pick(&req);
    f.node
        .on_observation(&req, &credential, Observation::ResponseId("msg_a".into()));
    for tokens in [10, 10, 15] {
        f.node.on_observation(
            &req,
            &credential,
            Observation::Usage(ThreadUsage {
                requests: 1,
                input_tokens: tokens,
                output_tokens: 2,
                ..Default::default()
            }),
        );
    }
    // Streams repeat the cumulative report on every event: no new op-log rows.
    let log = sap_store::Store::open(
        f.dir.join("state.sqlite"),
        sap_core::ids::NodeId("local".into()),
        Default::default(),
    )
    .unwrap();
    let before = sap_core::sync::ChangeLog::cursor(&log).unwrap();
    for _ in 0..3 {
        f.node.on_observation(
            &req,
            &credential,
            Observation::Usage(ThreadUsage {
                requests: 1,
                input_tokens: 15,
                output_tokens: 2,
                ..Default::default()
            }),
        );
    }
    assert_eq!(sap_core::sync::ChangeLog::cursor(&log).unwrap(), before);
    assert_eq!(f.pick(&f.request("parent", true, false, false)), credential);
    assert_eq!(f.pick(&f.request("parent", false, true, false)), credential);
    let parent = f
        .node
        .threads(false)
        .into_iter()
        .find(|t| t.key.id == "parent")
        .unwrap();
    assert_eq!(parent.requests, 1);
    f.node.on_outcome(
        &req,
        &credential,
        &AttemptResult {
            status: Some(200),
            error: None,
        },
    );
    assert_eq!(f.node.flow().stats.requests_3h, 1);
    let restored = sap_server::install(&f.rt, &f.dir.join("sap.yaml")).unwrap();
    assert_eq!(
        restored
            .threads(false)
            .into_iter()
            .find(|t| t.key.id == "parent")
            .unwrap()
            .account,
        parent.account
    );
    assert_eq!(restored.accounts().len(), 2);
}

#[tokio::test]
async fn node_exhaustion_requires_full_history_until_resent() {
    let f = Fixture::new(Provider::Claude);
    let req = f.request("parent", false, false, false);
    let first = f.pick(&req);
    f.node.on_outcome(
        &req,
        &first,
        &AttemptResult {
            status: Some(429),
            error: Some(cpa_server::sap_hooks::AttemptError::RateLimited),
        },
    );
    f.node.on_observation(
        &req,
        &first,
        Observation::Quota {
            observed_at: std::time::SystemTime::now(),
            signals: [
                ("Anthropic-Ratelimit-Unified-Status".into(), "rejected".into()),
                (
                    "Anthropic-Ratelimit-Unified-Representative-Claim".into(),
                    "five_hour".into(),
                ),
                ("Anthropic-Ratelimit-Unified-5h-Utilization".into(), "1".into()),
            ]
            .into(),
        },
    );
    // Quota arriving before a later generic 429 must also retain exhaustion.
    f.node.on_outcome(
        &req,
        &first,
        &AttemptResult {
            status: Some(429),
            error: Some(cpa_server::sap_hooks::AttemptError::RateLimited),
        },
    );
    for _ in 0..2 {
        match f.node.select(&f.request("parent", true, false, false), &f.candidates) {
            SapPick::Reply { status, body, .. } => {
                assert_eq!(status, 400);
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["type"],
                    "invalid_request_error"
                );
            }
            _ => panic!("expected forced resend"),
        }
    }
    let restored = sap_server::install(&f.rt, &f.dir.join("sap.yaml")).unwrap();
    assert!(matches!(
        restored.select(&f.request("parent", true, false, false), &f.candidates),
        SapPick::Reply { status: 400, .. }
    ));
    let second = f.pick(&f.request("parent", false, false, false));
    assert_ne!(second, first);
    f.node.on_observation(
        &f.request("parent", false, false, false),
        &second,
        Observation::ResponseId("msg_a".into()),
    );
    assert_eq!(f.pick(&f.request("parent", true, false, false)), second);
    assert_eq!(
        f.node
            .accounts()
            .iter()
            .filter(|a| a.state == sap_core::api::AccountState::Exhausted)
            .count(),
        1
    );
}

#[tokio::test]
async fn node_codex_confirmed_quota_moves_within_full_history_request() {
    for websocket in [false, true] {
        let f = Fixture::new(Provider::Codex);
        let req = f.request("thread", false, false, websocket);
        let first = f.pick(&req);
        f.node.on_observation(
            &req,
            &first,
            Observation::Quota {
                observed_at: std::time::SystemTime::now(),
                signals: [
                    ("X-Codex-Limit-Reached".into(), "true".into()),
                    ("X-Codex-Primary-Used-Percent".into(), "100".into()),
                    ("X-Codex-Primary-Window-Minutes".into(), "300".into()),
                    ("X-Codex-Primary-Reset-After-Seconds".into(), "3600".into()),
                ]
                .into(),
            },
        );
        f.node.on_outcome(
            &req,
            &first,
            &AttemptResult {
                status: Some(429),
                error: Some(cpa_server::sap_hooks::AttemptError::RateLimited),
            },
        );
        // Exhaustion moves immediately; a generic rate limit would keep/retry A.
        assert_ne!(f.pick(&req), first);
    }
}

#[tokio::test]
async fn node_codex_move_closes_websocket_and_http_rejects() {
    let f = Fixture::new(Provider::Codex);
    let req = f.request("thread", false, false, true);
    let first = f.pick(&req);
    f.node.on_outcome(
        &req,
        &first,
        &AttemptResult {
            status: Some(401),
            error: Some(cpa_server::sap_hooks::AttemptError::Unauthorized),
        },
    );
    assert!(matches!(
        f.node.select(&f.request("thread", true, false, true), &f.candidates),
        SapPick::CloseSocket
    ));
    assert!(matches!(
        f.node.select(&f.request("thread", true, false, false), &f.candidates),
        SapPick::Reply { status: 400, .. }
    ));
    assert_ne!(f.pick(&f.request("thread", false, false, true)), first);
}

#[tokio::test]
async fn node_manual_assignment_and_unknown_continuation() {
    let f = Fixture::new(Provider::Claude);
    assert!(matches!(
        f.node.select(&f.request("unknown", true, false, false), &f.candidates),
        SapPick::Reply { status: 400, .. }
    ));
    let req = f.request("thread", false, false, false);
    f.pick(&req);
    let key = req.identity.key.clone();
    f.node
        .assign_thread(&key, &AccountId("claude:account-1".into()))
        .unwrap();
    assert!(f.node.assign_thread(&key, &AccountId("codex:missing".into())).is_err());
    assert!(
        f.node
            .patch_account(
                &AccountId("claude:account-1".into()),
                sap_core::api::AccountPatch {
                    capacity_override: Some(Some(-1.0)),
                    ..Default::default()
                }
            )
            .is_err()
    );
}

#[tokio::test]
async fn node_two_loopback_nodes_replicate_assignment() {
    tokio::time::timeout(std::time::Duration::from_secs(8), async {
        let a = Fixture::new(Provider::Claude); let b = Fixture::new(Provider::Claude);
        let la = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let lb = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        for (f,id,peer,address) in [(&a,"a","b",lb.local_addr().unwrap()),(&b,"b","a",la.local_addr().unwrap())] {
            std::fs::write(f.dir.join("peer.secret"),b"loopback-test-secret").unwrap();
            std::fs::write(f.dir.join("sync.yaml"),format!("node: {id}\nrole: primary\nstore_path: sync.sqlite\nallow_loopback_peers: true\npeers:\n  - id: {peer}\n    url: http://{address}\n    secret_file: peer.secret\n")).unwrap();
        }
        let na = sap_server::install(&a.rt,&a.dir.join("sync.yaml")).unwrap();
        let nb = sap_server::install(&b.rt,&b.dir.join("sync.yaml")).unwrap();
        let ta = tokio::spawn(axum::serve(la,cpa_server::router(a.rt.clone()).into_make_service_with_connect_info::<std::net::SocketAddr>()).into_future());
        let tb = tokio::spawn(axum::serve(lb,cpa_server::router(b.rt.clone()).into_make_service_with_connect_info::<std::net::SocketAddr>()).into_future());
        struct Stop(tokio::task::JoinHandle<std::io::Result<()>>,tokio::task::JoinHandle<std::io::Result<()>>);
        impl Drop for Stop {fn drop(&mut self) {self.0.abort();self.1.abort();}}
        let _stop = Stop(ta,tb);
        let mut headers = http::HeaderMap::new(); headers.insert("x-claude-code-session-id","replicated".parse().unwrap()); headers.insert("x-claude-code-request-class","main".parse().unwrap());
        let hooks = a.rt.sap_hooks().unwrap();
        let req = hooks.identify("/v1/messages",&headers,br#"{"model":"test"}"#).unwrap();
        assert!(matches!(hooks.select(&req,&a.candidates),SapPick::Credential(_)));
        hooks.on_stream(&req, true);
        let expected = na.threads(false).into_iter().find(|t|t.key.id == "replicated").unwrap().account;
        loop { if nb.threads(false).iter().any(|t|t.key.id == "replicated" && t.account == expected) {break;} tokio::time::sleep(std::time::Duration::from_millis(20)).await; }
        loop {
            let remote = nb.nodes().into_iter().find(|n| n.id.0 == "a").unwrap();
            if remote.open_streams == Some(1) && remote.requests_per_minute == Some(1.0) {
                assert_eq!(remote.role, Some(sap_core::health::NodeRole::Primary));
                assert_eq!(remote.state, Some(sap_core::health::NodeState::Serving));
                assert!(remote.added_latency_p50_ms.unwrap() > 0.0);
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                assert!(remote.rss_bytes.unwrap() > 0);
                assert!(remote.telemetry_observed_at.is_some());
                assert!(remote.telemetry_received_at.is_some());
                assert!(!remote.telemetry_stale);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        hooks.on_stream(&req, false);
    }).await.unwrap();
}

#[tokio::test]
async fn node_http_hooks_pin_and_observe_loopback_upstream() {
    use tower::ServiceExt;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let capture = seen.clone();
        let upstream = axum::Router::new().fallback(move |request: axum::extract::Request| {
            let capture = capture.clone();
            async move {
                let (parts,body) = request.into_parts();
                let bytes = axum::body::to_bytes(body,16384).await.unwrap();
                capture.lock().unwrap().push((parts.headers,bytes));
                ([("content-type","application/json")],r#"{"id":"msg_a","type":"message","role":"assistant","content":[],"usage":{"input_tokens":12,"output_tokens":2}}"#)
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let f = Fixture::new_at(Provider::Claude,&format!("http://{}",listener.local_addr().unwrap()));
        let task = tokio::spawn(axum::serve(listener,upstream).into_future());
        struct Stop(tokio::task::JoinHandle<std::io::Result<()>>); impl Drop for Stop {fn drop(&mut self) {self.0.abort();}}
        let _stop = Stop(task);
        let app = cpa_server::router(f.rt.clone());
        for body in [r#"{ "model":"test", "max_tokens":10, "messages":[] }"#,r#"{"model":"test","max_tokens":10,"messages":[],"thread":{"type":"continue","previous_message_id":"msg_a"}}"#] {
            let req = http::Request::builder().method("POST").uri("/v1/messages")
                .header("content-type","application/json").header("x-claude-code-session-id","http-thread")
                .header("x-claude-code-request-class","main").header("x-sap-client-host","loopback-test")
                .body(axum::body::Body::from(body)).unwrap();
            let response = app.clone().oneshot(req).await.unwrap();
            assert_eq!(response.status(),200);
            let _ = axum::body::to_bytes(response.into_body(),16384).await.unwrap();
        }
        let seen = seen.lock().unwrap(); assert_eq!(seen.len(),2);
        assert_eq!(seen[0].0["authorization"],seen[1].0["authorization"]);
        assert!(seen.iter().all(|(h,_)| !h.contains_key("x-sap-client-host")));
        assert_eq!(f.node.threads(false).iter().find(|t| t.key.id == "http-thread").unwrap().requests,2);
    }).await.unwrap();
}

#[tokio::test]
async fn node_temporary_failures_keep_assignment_and_deadline_rejects() {
    let f = Fixture::new(Provider::Claude);
    let req = f.request("temporary", false, false, false);
    let first = f.pick(&req);
    for (status, error) in [
        (429, cpa_server::sap_hooks::AttemptError::RateLimited),
        (529, cpa_server::sap_hooks::AttemptError::Overloaded),
    ] {
        f.node.on_outcome(
            &req,
            &first,
            &AttemptResult {
                status: Some(status),
                error: Some(error),
            },
        );
        assert_eq!(f.pick(&req), first);
    }
    std::fs::write(
        f.dir.join("deadline.yaml"),
        "node: local\nrole: primary\nstore_path: state.sqlite\nrouting:\n  retry_deadline_secs: 0\n",
    )
    .unwrap();
    let node = sap_server::install(&f.rt, &f.dir.join("deadline.yaml")).unwrap();
    node.on_outcome(
        &req,
        &first,
        &AttemptResult {
            status: Some(429),
            error: Some(cpa_server::sap_hooks::AttemptError::RateLimited),
        },
    );
    assert!(matches!(
        node.select(&req, &f.candidates),
        SapPick::Reply { status: 429, .. }
    ));
    assert_eq!(
        node.threads(false)
            .iter()
            .find(|t| t.key.id == "temporary")
            .unwrap()
            .account,
        f.node
            .threads(false)
            .iter()
            .find(|t| t.key.id == "temporary")
            .unwrap()
            .account
    );
}

#[tokio::test]
async fn node_successful_compaction_is_counted_once_and_capacity_is_bounded() {
    let f = Fixture::new(Provider::Claude);
    let mut headers = http::HeaderMap::new();
    headers.insert("x-claude-code-session-id", "compact".parse().unwrap());
    headers.insert("x-claude-code-request-class", "compaction".parse().unwrap());
    let req = f
        .node
        .identify("/v1/messages", &headers, br#"{"model":"test","messages":[]}"#)
        .unwrap();
    let credential = f.pick(&req);
    for _ in 0..2 {
        f.node.on_outcome(
            &req,
            &credential,
            &AttemptResult {
                status: Some(200),
                error: None,
            },
        );
    }
    assert_eq!(
        f.node
            .threads(false)
            .iter()
            .find(|t| t.key.id == "compact")
            .unwrap()
            .compactions,
        1
    );
    std::fs::write(
        f.dir.join("bounded.yaml"),
        "node: bounded\nrole: primary\nstore_path: bounded.sqlite\nregistry_max: 1\n",
    )
    .unwrap();
    let node = sap_server::install(&f.rt, &f.dir.join("bounded.yaml")).unwrap();
    let first = node.identify("/v1/messages", &headers, br#"{"model":"test"}"#).unwrap();
    assert!(matches!(node.select(&first, &f.candidates), SapPick::Credential(_)));
    headers.insert("x-claude-code-session-id", "next".parse().unwrap());
    let next = node.identify("/v1/messages", &headers, br#"{"model":"test"}"#).unwrap();
    assert!(matches!(
        node.select(&next, &f.candidates),
        SapPick::Reply { status: 429, .. }
    ));
    drop(first);
    drop(next);
    let next = node.identify("/v1/messages", &headers, br#"{"model":"test"}"#).unwrap();
    assert!(matches!(node.select(&next, &f.candidates), SapPick::Credential(_)));
}

/// One HTTP/1.1 request over a fresh loopback connection; returns status and body.
async fn http_get(addr: std::net::SocketAddr, path: &str, bearer: Option<&str>) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let auth = bearer
        .map(|b| format!("Authorization: Bearer {b}\r\n"))
        .unwrap_or_default();
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{auth}Connection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let status = raw.split(' ').nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
    let body = raw
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_owned())
        .unwrap_or_default();
    (status, body)
}

#[tokio::test]
async fn installed_node_serves_management_api_and_dashboard() {
    let f = Fixture::new(Provider::Claude);
    std::fs::write(f.dir.join("config.yaml"), "").unwrap();
    let options = cpa_server::management::Options {
        local_password: "local-test-key".into(),
        standalone: true,
        ..Default::default()
    };
    let management = cpa_server::management::Management::with_options(f.rt.clone(), f.dir.join("config.yaml"), options);
    f.node.attach_management(&management, "local-test-key".into());
    let app = cpa_server::app(f.rt.clone(), cpa_server::management::router(management.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .into_future(),
    );

    let (status, _) = http_get(addr, "/sap/api/flow", None).await;
    assert_eq!(status, 401, "the API requires the management key");
    let (status, body) = http_get(addr, "/sap/api/flow", Some("local-test-key")).await;
    assert_eq!(status, 200, "flow with the management key: {body}");
    assert!(body.contains("\"node\":\"local\""), "flow names this node: {body}");
    let (status, body) = http_get(
        addr,
        "/v8/management/routing/reset-aware/status",
        Some("local-test-key"),
    )
    .await;
    assert_eq!(status, 200, "visualizer status: {body}");
    assert!(body.contains("thread-affinity"));
    let (status, body) = http_get(addr, "/sap/", None).await;
    assert_eq!(status, 200);
    assert!(body.to_ascii_lowercase().contains("<html"), "dashboard index is served");
    let (status, _) = http_get(addr, sap_core::health::HEALTH_PATH, None).await;
    assert_eq!(status, 200);
    server.abort();
}

#[tokio::test]
async fn active_refresh_is_singleflight_and_reports_probe_sources_and_sanitized_errors() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let status = Arc::new(AtomicUsize::new(200));
    let app = axum::Router::new().route("/api/oauth/usage", axum::routing::get({
        let calls = calls.clone();
        let status = status.clone();
        move |headers: http::HeaderMap, query: axum::extract::RawQuery| {
            let calls = calls.clone();
            let status = status.clone();
            async move {
                assert!(headers["authorization"].to_str().unwrap().starts_with("Bearer private-test-"));
                assert_eq!(headers["anthropic-beta"], "oauth-2025-04-20");
                // Reset-grant reads share the path; count usage reads only.
                if query.0.is_none() {
                    calls.fetch_add(1, Ordering::SeqCst);
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                (http::StatusCode::from_u16(status.load(Ordering::SeqCst) as u16).unwrap(),
                    axum::Json(serde_json::json!({"five_hour":{"utilization":25,"resets_at":"2030-01-01T00:00:00Z"},"seven_day":{"utilization":45},"error":"secret upstream body"})))
            }
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let f = Fixture::with_auth(Provider::Claude, &format!("http://{address}"), true);
    let first = tokio::spawn({
        let node = f.node.clone();
        async move { node.reset_aware_refresh().await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while calls.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(f.node.reset_aware_status().polling);
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let first = f.node.reset_aware_refresh().await;
    assert!(!first.polling);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    for account in &first.accounts {
        assert_eq!(account.five_hour.as_ref().unwrap().source.as_deref(), Some("probe"));
        assert_eq!(account.five_hour.as_ref().unwrap().used_percent, 25.0);
        assert!(account.last_poll_at.is_some());
        assert!(account.last_poll_error.is_none());
    }
    assert_eq!(f.node.reset_aware_history(1).accounts[0].samples.len(), 1);
    status.store(403, Ordering::SeqCst);
    let failed = f.node.reset_aware_refresh().await;
    for account in &failed.accounts {
        assert_eq!(
            account.last_poll_error.as_deref(),
            Some("Usage endpoint returned HTTP 403")
        );
        assert_eq!(account.five_hour.as_ref().unwrap().used_percent, 25.0);
    }
    status.store(200, Ordering::SeqCst);
    assert!(
        f.node
            .reset_aware_refresh()
            .await
            .accounts
            .iter()
            .all(|a| a.last_poll_error.is_none())
    );
    server.abort();
}

#[tokio::test]
async fn model_entitlement_moves_thread_without_revoking_account() {
    let f = Fixture::new(Provider::Codex);
    let request = f.request("entitlement", false, false, false);
    let first = f.pick(&request);
    f.node.on_outcome(
        &request,
        &first,
        &AttemptResult {
            status: Some(403),
            error: Some(cpa_server::sap_hooks::AttemptError::ModelIneligible),
        },
    );
    assert_ne!(f.pick(&request), first);
    assert!(
        f.node
            .accounts()
            .iter()
            .all(|a| a.state != sap_core::api::AccountState::LoginNeeded)
    );
}

/// A login whose access token expired (its refreshes kept failing) asks for a new
/// sign-in on this node, though no request was refused.
#[tokio::test]
async fn an_expired_login_asks_for_a_new_sign_in() {
    use sap_core::api::{AccountState, LoginState, NodeLogin};
    let f = Fixture::new(Provider::Claude);
    let mut expired = (*f.rt.store().snapshot()[0]).clone();
    expired
        .metadata
        .insert("expired".into(), serde_json::json!("2020-01-01T00:00:00Z"));
    f.rt.store().upsert(expired);
    let accounts = f.node.accounts();
    let local = sap_core::ids::NodeId("local".into());
    let needed: Vec<_> = accounts
        .iter()
        .filter(|a| a.state == AccountState::LoginNeeded)
        .collect();
    assert_eq!(needed.len(), 1);
    assert_eq!(
        needed[0].logins,
        [NodeLogin {
            node: local.clone(),
            state: LoginState::LoginNeeded
        }]
    );
    assert_eq!(needed[0].login_needed_on, [local]);
}

/// A 401 that lands just after a refresh rotated the token asks for a new sign-in, but
/// the retry on the same login succeeds, which clears it.
#[tokio::test]
async fn a_success_after_a_401_clears_login_needed() {
    let f = Fixture::new(Provider::Claude);
    let request = f.request("rotated", false, false, false);
    let credential = f.pick(&request);
    let login_needed = || {
        f.node
            .accounts()
            .iter()
            .any(|a| a.state == sap_core::api::AccountState::LoginNeeded)
    };
    f.node.on_outcome(
        &request,
        &credential,
        &AttemptResult {
            status: Some(401),
            error: None,
        },
    );
    assert!(login_needed());
    f.node.on_outcome(
        &request,
        &credential,
        &AttemptResult {
            status: Some(200),
            error: None,
        },
    );
    assert!(!login_needed());
}

fn unauthorized() -> AttemptResult {
    AttemptResult {
        status: Some(401),
        error: Some(cpa_server::sap_hooks::AttemptError::Unauthorized),
    }
}

/// A plan change saves a second login file for the same account. The old file's 401
/// must fall over to the new one instead of rejecting the thread with a 429.
#[tokio::test]
async fn a_refused_login_falls_over_to_the_accounts_other_login() {
    let f = Fixture::new(Provider::Codex);
    for c in f.rt.store().snapshot().iter() {
        let mut same = (**c).clone();
        same.metadata.insert("account_id".into(), serde_json::json!("shared"));
        f.rt.store().upsert(same);
    }
    let login_needed = || {
        f.node
            .accounts()
            .iter()
            .any(|a| a.id.0 == "codex:shared" && a.state == sap_core::api::AccountState::LoginNeeded)
    };
    let request = f.request("two-logins", false, false, false);
    let stale = f.pick(&request);
    f.node.on_outcome(&request, &stale, &unauthorized());
    let working = f.pick(&request);
    assert_ne!(working, stale);
    assert!(!login_needed());
    // New threads skip the refused login too.
    assert_eq!(f.pick(&f.request("next", false, false, false)), working);
    // With both refused, the account does need a new sign-in.
    f.node.on_outcome(&request, &working, &unauthorized());
    assert!(login_needed());
    assert!(matches!(
        f.node.select(&request, &f.candidates),
        SapPick::Reply { status: 429, .. }
    ));
}

/// A thread refused on its only login works again once the account signs in.
#[tokio::test]
async fn a_new_sign_in_releases_a_thread_refused_on_its_only_login() {
    let f = Fixture::new(Provider::Codex);
    let request = f.request("signed-in-again", false, false, false);
    let first = f.pick(&request);
    let only: Vec<_> = f.candidates.iter().filter(|c| c.credential == first).cloned().collect();
    f.node.on_outcome(&request, &first, &unauthorized());
    assert!(matches!(
        f.node.select(&request, &only),
        SapPick::Reply { status: 429, .. }
    ));
    let mut renewed = (*f.rt.store().get(&first).unwrap()).clone();
    renewed
        .metadata
        .insert("last_refresh".into(), serde_json::json!("2099-01-01T00:00:00Z"));
    f.rt.store().upsert(renewed);
    assert!(matches!(f.node.select(&request, &only), SapPick::Credential(c) if c == first));
}

#[tokio::test]
async fn active_refresh_codex_exhaustion_recovers_from_usage_endpoint() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let exhausted = Arc::new(AtomicBool::new(true));
    let app = axum::Router::new().route(
        "/backend-api/wham/usage",
        axum::routing::get({
            let exhausted = exhausted.clone();
            move || {
                let exhausted = exhausted.load(Ordering::SeqCst);
                async move {
                    axum::Json(serde_json::json!({
                        "rate_limit": {"allowed":!exhausted,"limit_reached":exhausted,
                            "primary_window":{"used_percent":if exhausted {100} else {10},
                                "limit_window_seconds":18000,"reset_at":1900000000},
                            "secondary_window":{"used_percent":20,"limit_window_seconds":604800}}
                    }))
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let f = Fixture::with_auth(Provider::Codex, &format!("http://{address}"), true);
    let request = f.request("refresh-recovery", false, false, false);
    let first = f.pick(&request);
    f.node.on_observation(
        &request,
        &first,
        Observation::Quota {
            observed_at: std::time::SystemTime::now(),
            signals: [("x-codex-limit-reached".into(), "true".into())].into(),
        },
    );
    let guarded = f.node.reset_aware_refresh().await;
    assert!(guarded.accounts.iter().all(|a| a.state == "guarded"));
    exhausted.store(false, Ordering::SeqCst);
    let recovered = f.node.reset_aware_refresh().await;
    assert!(
        recovered
            .accounts
            .iter()
            .all(|a| a.state == "normal" && a.last_poll_error.is_none())
    );
    assert_eq!(
        f.pick(&request),
        first,
        "fresh allowed usage supersedes the thread's old exhaustion"
    );
    // Passive observations cannot claim a successful usage poll.
    let keys = Fixture::new(Provider::Claude);
    let unsupported = keys.node.reset_aware_refresh().await;
    assert!(
        unsupported
            .accounts
            .iter()
            .all(|a| a.last_poll_error.as_deref() == Some("Usage probe requires a subscription OAuth credential"))
    );
    server.abort();
}

#[tokio::test]
async fn refresh_recovers_a_claude_quota_reset_with_a_saved_cooldown() {
    use cpa_core::exec::{ExecError, FailureScope};
    use cpa_server::runtime::{Outcome, Selection};
    use std::time::{Duration, SystemTime};

    let app = axum::Router::new().route(
        "/api/oauth/usage",
        axum::routing::get(|| async {
            axum::Json(serde_json::json!({
                "five_hour": {"utilization": 0},
                "seven_day": {"utilization": 0},
            }))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let f = Fixture::with_auth(Provider::Claude, &format!("http://{address}"), true);
    let request = f.request("external-reset", false, false, false);
    let credential = f.pick(&request);
    let account = f.node.threads(false)[0].account.clone().unwrap();
    let observed_at = sap_core::Utc::now();
    let reset_at = observed_at.timestamp() + 3600;

    let store = f.rt.store();
    let mut target = Selection::new("claude", "test");
    target.exclude = f
        .candidates
        .iter()
        .filter(|c| c.credential != credential)
        .map(|c| c.credential.clone())
        .collect();
    let lease = store.select(target.clone()).unwrap();
    let mut quota_error = ExecError::local(429, FailureScope::Credential, "rate limit");
    quota_error.retry_after = Some(Duration::from_secs(3600));
    lease.note("test", &Outcome::Failure(quota_error));
    let mut unrelated = ExecError::local(429, FailureScope::Model, "short model rate limit");
    unrelated.retry_after = Some(Duration::from_secs(30));
    // A different model's own shorter limit can be recorded while a credential is cooling.
    lease.note("other", &Outcome::Failure(unrelated));
    lease.complete(Outcome::Cancelled);

    f.node.on_observation(
        &request,
        &credential,
        Observation::Quota {
            observed_at: observed_at.into(),
            signals: [
                ("anthropic-ratelimit-unified-5h-utilization".into(), "1".into()),
                ("anthropic-ratelimit-unified-5h-status".into(), "rejected".into()),
                ("anthropic-ratelimit-unified-5h-reset".into(), reset_at.to_string()),
                ("retry-after".into(), "3600".into()),
            ]
            .into(),
        },
    );
    let view = || f.node.accounts().into_iter().find(|a| a.id == account).unwrap();
    assert_eq!(view().state, sap_core::api::AccountState::Exhausted);
    assert!(store.select(target.clone()).is_none());

    // An older version could clear the exhaustion flag while leaving the stale cooldown.
    f.node.on_observation(
        &request,
        &credential,
        Observation::Quota {
            observed_at: SystemTime::now(),
            signals: [("anthropic-ratelimit-unified-status".into(), "allowed".into())].into(),
        },
    );
    assert_eq!(view().state, sap_core::api::AccountState::Cooling);

    f.node.reset_aware_refresh().await;
    assert!(matches!(
        view().state,
        sap_core::api::AccountState::Active | sap_core::api::AccountState::Idle
    ));
    assert!(
        store.select(target).is_some(),
        "the scheduler can use the recovered credential"
    );
    let model_cooldowns: Vec<_> = store.cooldowns(&credential).into_iter().map(|c| c.model).collect();
    assert_eq!(model_cooldowns, ["other"]);
    server.abort();
}

#[tokio::test]
async fn claude_upgrade_refreshes_plan_and_drops_the_old_five_hour_window() {
    let app = axum::Router::new()
        .route(
            "/api/oauth/profile",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"organization": {
                    "plan_display_name": "Ultra",
                    "rate_limit_tier": "default_claude_max_20x",
                }}))
            }),
        )
        .route(
            "/api/oauth/usage",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({
                    "five_hour": null,
                    "seven_day": {"utilization": 0},
                }))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let f = Fixture::with_auth(Provider::Claude, &format!("http://{address}"), true);
    let request = f.request("plan-upgrade", false, false, false);
    let credential = f.pick(&request);
    let account = f.node.threads(false)[0].account.clone().unwrap();
    let view = || f.node.accounts().into_iter().find(|a| a.id == account).unwrap();
    let observed_at = sap_core::Utc::now();
    let reset_at = observed_at.timestamp() + 3600;
    f.node.on_observation(
        &request,
        &credential,
        Observation::Quota {
            observed_at: observed_at.into(),
            signals: [
                ("anthropic-ratelimit-unified-5h-utilization".into(), "1".into()),
                ("anthropic-ratelimit-unified-5h-status".into(), "rejected".into()),
                ("anthropic-ratelimit-unified-5h-reset".into(), reset_at.to_string()),
            ]
            .into(),
        },
    );
    assert_eq!(view().state, sap_core::api::AccountState::Exhausted);
    assert_eq!(view().plan, None);

    f.node.reset_aware_refresh().await;
    let upgraded = view();
    assert_eq!(upgraded.plan.as_deref(), Some("Ultra"));
    assert_eq!(upgraded.capacity_multiplier, 20.0);
    assert_eq!(upgraded.capacity_source, sap_core::account::CapacitySource::Plan);
    assert_eq!(upgraded.available_at, None);
    // Ultra has no five-hour limit, so the old window is gone rather than reset.
    assert!(
        upgraded
            .windows
            .iter()
            .all(|w| w.kind != sap_core::quota::WindowKind::FiveHour)
    );
    assert!(!upgraded.stale);

    f.node.on_observation(
        &request,
        &credential,
        Observation::Quota {
            observed_at: std::time::SystemTime::now(),
            signals: [(
                "anthropic-ratelimit-unified-rate-limit-tier".into(),
                "default_claude_max_20x".into(),
            )]
            .into(),
        },
    );
    assert_eq!(view().plan.as_deref(), Some("Ultra"));
    server.abort();
}

#[tokio::test]
async fn manual_reset_is_listed_spent_once_and_clears_exhaustion() {
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU16, Ordering},
    };
    let spent = Arc::new(AtomicBool::new(false));
    let consume_status = Arc::new(AtomicU16::new(500));
    let ids = Arc::new(Mutex::new(Vec::<String>::new()));
    let app = axum::Router::new()
        .route(
            "/backend-api/wham/usage",
            axum::routing::get({
                let spent = spent.clone();
                move || {
                    let limited = !spent.load(Ordering::SeqCst);
                    async move {
                        axum::Json(serde_json::json!({"rate_limit": {"allowed": !limited, "limit_reached": limited,
                            "primary_window": {"used_percent": if limited {100} else {0}, "limit_window_seconds": 18000, "reset_at": 1900000000}}}))
                    }
                }
            }),
        )
        .route(
            "/backend-api/wham/rate-limit-reset-credits",
            axum::routing::get({
                let spent = spent.clone();
                move || {
                    let left = u32::from(!spent.load(Ordering::SeqCst));
                    async move { axum::Json(serde_json::json!({"available_count": left, "credits": []})) }
                }
            }),
        )
        .route(
            "/backend-api/wham/rate-limit-reset-credits/consume",
            axum::routing::post({
                let (spent, consume_status, ids) = (spent.clone(), consume_status.clone(), ids.clone());
                move |axum::Json(body): axum::Json<serde_json::Value>| {
                    ids.lock().unwrap().push(body["redeem_request_id"].as_str().unwrap().to_owned());
                    let status = consume_status.load(Ordering::SeqCst);
                    if status == 200 {
                        spent.store(true, Ordering::SeqCst);
                    }
                    async move {
                        (http::StatusCode::from_u16(status).unwrap(), axum::Json(serde_json::json!({"code": "reset"})))
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let f = Fixture::with_auth(Provider::Codex, &format!("http://{address}"), true);
    f.node.reset_aware_refresh().await;
    let account = f.node.accounts()[0].id.clone();
    let view = |id: &sap_core::ids::AccountId| f.node.accounts().into_iter().find(|a| &a.id == id).unwrap();
    let before = view(&account);
    assert_eq!(before.state, sap_core::api::AccountState::Exhausted);
    let resets = before.resets.expect("the refresh reads resets");
    assert_eq!((resets.available, resets.blocked, resets.error), (1, None, None));

    // An unanswered spend is retried with the same request ID.
    let unanswered = f.node.use_reset(&account).await.unwrap_err();
    assert_eq!(unanswered.status, 502);
    consume_status.store(200, Ordering::SeqCst);
    let result = f.node.use_reset(&account).await.unwrap();
    assert_eq!(result.outcome, sap_core::api::ResetOutcome::Reset);
    let ids = ids.lock().unwrap().clone();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], ids[1], "the retry reuses the request ID");
    assert_ne!(result.account.state, sap_core::api::AccountState::Exhausted);
    let after = result.account.resets.unwrap();
    assert_eq!((after.available, after.blocked.as_deref()), (0, Some("No resets left")));
    server.abort();
}

/// A Codex WebSocket turn shows as streaming while upstream events flow, every frame
/// refreshes the thread's `last_seen`, and the stream closes with the turn.
#[tokio::test]
async fn node_codex_websocket_turns_stream_and_refresh_activity() {
    use futures_util::StreamExt;
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        async fn upstream_turns(mut socket: axum::extract::ws::WebSocket) {
            use axum::extract::ws::Message;
            while socket.recv().await.is_some() {
                for event in [
                    r#"{"type":"response.created","response":{"id":"resp_a","output":[]}}"#,
                    r#"{"type":"response.completed","response":{"id":"resp_a","output":[],"usage":{"input_tokens":3,"output_tokens":1}}}"#,
                ] {
                    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                    let _ = socket.send(Message::Text(event.into())).await;
                }
            }
        }
        let upstream = axum::Router::new()
            .fallback(|ws: axum::extract::ws::WebSocketUpgrade| async move { ws.on_upgrade(upstream_turns) });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let f = Fixture::new_websocket(&format!("http://{}", listener.local_addr().unwrap()));
        let _upstream = tokio::spawn(axum::serve(listener, upstream).into_future());
        let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy.local_addr().unwrap();
        let _proxy = tokio::spawn(axum::serve(proxy, cpa_server::router(f.rt.clone())).into_future());
        let mut socket = wreq::Client::new()
            .websocket(format!("ws://{proxy_addr}/backend-api/codex/responses"))
            .header("thread-id", "ws-thread")
            .header("session-id", "ws-thread")
            .send()
            .await
            .unwrap()
            .into_websocket()
            .await
            .unwrap();
        let thread = || f.node.threads(false).into_iter().find(|t| t.key.id == "ws-thread");
        let frames = [
            r#"{"type":"response.create","model":"test","generate":false,"input":[]}"#,
            r#"{"type":"response.create","model":"test","previous_response_id":"resp_a","input":[]}"#,
            r#"{"type":"response.create","model":"test","previous_response_id":"resp_a","input":[]}"#,
        ];
        let mut seen = Vec::new();
        for (turn, frame) in frames.into_iter().enumerate() {
            socket.send(wreq::ws::message::Message::text(frame)).await.unwrap();
            loop {
                let wreq::ws::message::Message::Text(text) = socket.next().await.unwrap().unwrap() else {
                    continue;
                };
                if text.contains("response.created") {
                    let t = thread().unwrap();
                    assert!(t.streaming, "turn {turn} streams after response.created: {t:?}");
                    seen.push(t.last_seen);
                }
                if text.contains("response.completed") {
                    break;
                }
            }
        }
        assert!(seen.windows(2).all(|w| w[1] > w[0]), "every frame refreshed last_seen: {seen:?}");
        drop(socket);
        for _ in 0..100 {
            if !thread().unwrap().streaming {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("stream stayed open after the socket closed");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn zero_length_codex_window_is_dropped_and_the_forecast_finishes() {
    use sap_core::quota::WindowKind;
    let f = Fixture::new(Provider::Codex);
    let request = f.request("zero-window", false, false, false);
    let credential = f.pick(&request);
    // Codex Pro Lite's response headers report its missing secondary window as zero
    // minutes long, resetting now. Forecasting that window used to loop forever.
    f.node.on_observation(
        &request,
        &credential,
        Observation::Quota {
            observed_at: std::time::SystemTime::now(),
            signals: [
                ("x-codex-primary-used-percent".into(), "40".into()),
                ("x-codex-primary-window-minutes".into(), "10080".into()),
                ("x-codex-primary-reset-after-seconds".into(), "86400".into()),
                ("x-codex-secondary-used-percent".into(), "0".into()),
                ("x-codex-secondary-window-minutes".into(), "0".into()),
                ("x-codex-secondary-reset-after-seconds".into(), "0".into()),
            ]
            .into(),
        },
    );
    let node = f.node.clone();
    let forecast = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tokio::task::spawn_blocking(move || node.forecast()),
    )
    .await
    .expect("the forecast finishes")
    .unwrap()
    .unwrap();
    let kinds: Vec<_> = forecast
        .accounts
        .iter()
        .flat_map(|a| a.windows.iter().map(|w| w.kind.clone()))
        .collect();
    assert!(kinds.contains(&WindowKind::Weekly), "{kinds:?}");
    assert!(!kinds.iter().any(|k| matches!(k, WindowKind::Other(_))), "{kinds:?}");
}

async fn eventually(check: impl Fn() -> bool) {
    let started = std::time::Instant::now();
    while !check() {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "registry never caught up"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn threads_synced_from_a_peer_reach_the_registry() {
    use sap_core::ids::{NodeId, ThreadKey};
    use sap_core::sync::ChangeLog;
    use sap_core::thread::{Assignment, ClientKind, LineageKind, ThreadRecord};
    let f = Fixture::new(Provider::Claude);
    // A second handle on the node's database, standing in for the sync agent.
    let local = sap_store::Store::open(f.dir.join("state.sqlite"), NodeId("local".into()), Default::default()).unwrap();
    let peer = sap_store::Store::open_in_memory(NodeId("peer".into())).unwrap();
    let sync = || {
        let batch = peer.changes_since(&local.cursor().unwrap(), 1000).unwrap();
        local.apply_remote(&batch.changes).unwrap();
    };
    let key = ThreadKey::new(Provider::Claude, "from-peer");
    let mut record = ThreadRecord {
        key: key.clone(),
        client: ClientKind::ClaudeCode,
        lineage: LineageKind::Root,
        root_session: "from-peer".into(),
        parent: None,
        client_host: None,
        agent_label: None,
        title: None,
        assignment: None,
        compaction_generation: 0,
        last_response_id: None,
        first_seen: sap_core::Utc::now(),
        last_seen: sap_core::Utc::now(),
        serving_node: Some(NodeId("peer".into())),
        open_streams: 0,
        usage: Default::default(),
    };
    let view = |node: &Arc<sap_server::Node>| node.threads(false).into_iter().find(|t| t.key == key);

    peer.put_thread(record.clone()).unwrap();
    sync();
    eventually(|| view(&f.node).is_some()).await;

    // Later edits from the peer arrive too, after the first pass has set the cursor.
    record.last_seen += chrono::Duration::seconds(1);
    record.title = Some("renamed on the peer".into());
    record.assignment = Some(Assignment {
        account: AccountId("claude:peer-account".into()),
        reason: sap_core::routing::Reason::Kept,
        at: sap_core::Utc::now(),
    });
    peer.put_thread(record.clone()).unwrap();
    sync();
    eventually(|| {
        view(&f.node).is_some_and(|t| {
            t.title.as_deref() == Some("renamed on the peer") && t.account.is_some_and(|a| a.0 == "claude:peer-account")
        })
    })
    .await;

    // So do deletions.
    peer.delete_thread(&key).unwrap();
    sync();
    eventually(|| view(&f.node).is_none()).await;
}
