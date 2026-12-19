use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use http::{HeaderMap, Request, Response, Uri, header};
use http_body_util::{BodyExt, StreamBody};
use hyper::{body::Incoming, client::conn::http1::SendRequest};
use hyper_util::rt::TokioIo;
use tokio::{net::TcpStream, task::JoinHandle};

use crate::{
    config::{Config, Server},
    failover,
    health::{Health, Lease},
    websocket,
};

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub type Body = http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>;

pub fn full(bytes: impl Into<Bytes>) -> Body {
    http_body_util::Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

#[derive(Clone)]
pub struct Proxy {
    pub config: Arc<Config>,
    pub health: Arc<Health>,
    pub(crate) oauth: Arc<crate::oauth::Relay>,
    pub(crate) lend: Arc<crate::lend::Lender>,
}

pub struct Connection {
    pub sender: SendRequest<Body>,
    task: JoinHandle<()>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

// No request is constructed or polled until TCP and HTTP setup have succeeded.
pub async fn connect(server: &Server, timeout_ms: u64) -> anyhow::Result<Connection> {
    tokio::time::timeout(Duration::from_millis(timeout_ms), async {
        let uri: Uri = server.base_url.parse()?;
        let host = uri.host().ok_or_else(|| anyhow::anyhow!("missing host"))?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let stream = TcpStream::connect((host, uri.port_u16().unwrap_or(80))).await?;
        stream.set_nodelay(true)?;
        handshake(stream).await
    })
    .await?
}

/// HTTP/1.1 over an established transport; the connection task lives as long as
/// the returned `Connection`.
pub async fn handshake<T>(io: T) -> anyhow::Result<Connection>
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(io)).await?;
    let task = tokio::spawn(async move {
        let _ = connection.with_upgrades().await;
    });
    Ok(Connection { sender, task })
}

/// Paths whose client credential the router replaces with the client key.
fn is_inference(path: &str) -> bool {
    path.starts_with("/v1/") || path.starts_with("/backend-api/")
}

pub fn strip_hop_headers(headers: &mut HeaderMap) {
    let nominated: Vec<_> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| http::HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect();
    for name in nominated {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

/// The outcome of sending one request to one server.
pub enum Attempt {
    /// The connection failed, so the request was not sent and can go elsewhere.
    Unreachable(String, Request<Body>),
    /// The response the client gets from this server, already streaming.
    Answered(Response<Body>),
}

pub async fn forward(proxy: Proxy, request: Request<Body>) -> Response<Body> {
    if request.uri().path().starts_with("/sap/oauth/") {
        return crate::oauth_helper::serve(proxy.config.clone(), proxy.oauth.clone(), request).await;
    }
    if request.method() == http::Method::GET && request.uri().path() == "/sap/router/status" {
        let mut status = serde_json::to_value(proxy.health.status()).unwrap();
        status["claude"] = proxy.lend.status();
        return Response::builder()
            .header("content-type", "application/json")
            .body(full(serde_json::to_vec(&status).unwrap()))
            .unwrap();
    }
    if request.method() == http::Method::GET && request.uri().path() == "/sap/router/tier" {
        return Response::builder()
            .header("content-type", "text/plain; charset=utf-8")
            .body(full(proxy.lend.status_line()))
            .unwrap();
    }
    if proxy.lend.takes(&request) {
        return crate::lend::forward(proxy, request).await;
    }
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let mut request = request;
    let mut last_error = String::from("no server configured");
    for index in proxy.health.candidates() {
        match attempt(proxy.clone(), index, request).await {
            Attempt::Answered(response) => return response,
            Attempt::Unreachable(error, unsent) => {
                last_error = error;
                request = unsent;
            }
        }
    }
    failover::overloaded(&method, &path, &last_error)
}

/// Sends `request` to server `index`, streaming whatever it answers.
pub async fn attempt(proxy: Proxy, index: usize, mut request: Request<Body>) -> Attempt {
    let upgrade = websocket::is_upgrade(&request);
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let name = proxy.health.name(index).to_owned();
    if !proxy.health.is_preferred(index) {
        tracing::info!(
            server = %name,
            state = ?proxy.health.state(index),
            "{method} {path}: no stable server, trying this one anyway"
        );
    }
    let mut lease = proxy.health.lease(index);
    let mut connection = match connect(&proxy.config.servers[index], proxy.config.connect_timeout_ms).await {
        Ok(connection) => connection,
        Err(error) => {
            let reason = format!("connect to {name} failed: {error:#}");
            tracing::warn!(server = %name, "{method} {path}: {reason}");
            proxy
                .health
                .observe(index, Err(format!("request connect failed: {error:#}")));
            return Attempt::Unreachable(reason, request);
        }
    };
    strip_hop_headers(request.headers_mut());
    if upgrade {
        request
            .headers_mut()
            .insert(header::CONNECTION, "upgrade".parse().unwrap());
        request
            .headers_mut()
            .insert(header::UPGRADE, "websocket".parse().unwrap());
    }
    let uri: Uri = proxy.config.servers[index].base_url.parse().unwrap();
    request
        .headers_mut()
        .insert(header::HOST, uri.authority().unwrap().as_str().parse().unwrap());
    request.headers_mut().insert(
        sap_core::health::CLIENT_HOST_HEADER,
        proxy.config.client_host.parse().unwrap(),
    );
    if let Some(auth) = &proxy.config.client_auth
        && is_inference(request.uri().path())
    {
        request.headers_mut().remove("x-api-key");
        request.headers_mut().insert(header::AUTHORIZATION, auth.clone());
    }
    // Preserve the raw path/query, including percent escapes and ordering.
    *request.uri_mut() = request
        .uri()
        .path_and_query()
        .map_or_else(|| "/".parse().unwrap(), |p| p.as_str().parse().unwrap());
    *request.version_mut() = http::Version::HTTP_11;
    let client_upgrade = upgrade.then(|| hyper::upgrade::on(&mut request));
    // Waiting for headers counts as a stalled stream: a probe blip on a slow link
    // must not cancel a request the server is still answering, since it cannot be
    // replayed elsewhere anyway.
    let sent = std::time::Instant::now();
    let response = tokio::select! {
        biased;
        _ = proxy.health.lost_and_stalled(&mut lease, || sent.elapsed()) => {
            return Attempt::Answered(failover::overloaded(&method, &path, &format!("{name} went down before response headers")));
        }
        response = connection.sender.send_request(request) => response,
    };
    let mut response = match response {
        Ok(response) => response,
        // Transmission began: never replay an ambiguous request, including a GET.
        Err(error) => {
            return Attempt::Answered(failover::overloaded(
                &method,
                &path,
                &format!("{name} failed before response headers: {error}"),
            ));
        }
    };
    if response.status() == http::StatusCode::SWITCHING_PROTOCOLS {
        let Some(client_upgrade) = client_upgrade else {
            return Attempt::Answered(failover::overloaded(
                &method,
                &path,
                &format!("{name} upgraded a non-upgrade request"),
            ));
        };
        let server_upgrade = hyper::upgrade::on(&mut response);
        strip_hop_headers(response.headers_mut());
        response
            .headers_mut()
            .insert(header::CONNECTION, "upgrade".parse().unwrap());
        response
            .headers_mut()
            .insert(header::UPGRADE, "websocket".parse().unwrap());
        tokio::spawn(websocket::relay(
            client_upgrade,
            server_upgrade,
            proxy.health.clone(),
            lease,
            connection,
        ));
        let (parts, _) = response.into_parts();
        return Attempt::Answered(Response::from_parts(parts, full("")));
    }
    strip_hop_headers(response.headers_mut());
    let (parts, body) = response.into_parts();
    if parts.status.is_success() && (path == "/sap/api/accounts/login" || path.ends_with("/oauth/auth-url")) {
        let bytes = match http_body_util::Limited::new(body, 65536).collect().await {
            Ok(body) => body.to_bytes(),
            Err(_) => {
                return Attempt::Answered(
                    Response::builder()
                        .status(502)
                        .header("content-type", "application/json")
                        .body(full(
                            serde_json::json!({"message": "Invalid OAuth login response"}).to_string(),
                        ))
                        .unwrap(),
                );
            }
        };
        if let Err(error) = proxy
            .oauth
            .register(&bytes, &proxy.config.servers[index].base_url)
            .await
        {
            return Attempt::Answered(
                Response::builder()
                    .status(502)
                    .header("content-type", "application/json")
                    .body(full(serde_json::json!({"message": error.to_string()}).to_string()))
                    .unwrap(),
            );
        }
        return Attempt::Answered(Response::from_parts(parts, full(bytes)));
    }
    // The stream owns the upstream connection until EOF or until its server is lost.
    let transfer = Transfer {
        health: proxy.health.clone(),
        lease,
        connection,
        label: format!("{method} {path}"),
        last_data: std::time::Instant::now(),
    };
    Attempt::Answered(Response::from_parts(parts, streamed(body, transfer)))
}

/// What a response stream holds on to: its upstream connection and server lease.
struct Transfer {
    health: Arc<Health>,
    lease: Lease,
    connection: Connection,
    label: String,
    last_data: std::time::Instant,
}

fn streamed(body: Incoming, transfer: Transfer) -> Body {
    let stream = futures_util::stream::unfold(Some((body, transfer)), |state| async move {
        let (mut body, mut transfer) = state?;
        let next = {
            let Transfer {
                health,
                lease,
                last_data,
                ..
            } = &mut transfer;
            let since = *last_data;
            tokio::select! {
                biased;
                _ = health.lost_and_stalled(lease, || since.elapsed()) => None,
                frame = body.frame() => Some(frame),
            }
        };
        let aborted = |reason: &str| {
            let server = transfer.health.name(transfer.lease.index);
            tracing::warn!(server = %server, "{}: response stream aborted: {reason}", transfer.label);
            Some((
                Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionAborted,
                    reason.to_owned(),
                )),
                None,
            ))
        };
        match next {
            None => aborted("server down and stream stalled, another server available"),
            Some(Some(Ok(frame))) => {
                transfer.last_data = std::time::Instant::now();
                Some((Ok(frame), Some((body, transfer))))
            }
            Some(Some(Err(error))) => aborted(&format!("upstream stream failed: {error}")),
            Some(None) => {
                drop(transfer.connection);
                None
            }
        }
    });
    StreamBody::new(stream)
        .map_err(|error| -> BoxError { Box::new(error) })
        .boxed_unsync()
}
