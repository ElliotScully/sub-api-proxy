//! The backup tier for Claude: Andy software factory's pool, through its lend edge.
//!
//! Only `POST /v1/messages` and `/v1/messages/count_tokens` take this path, and only
//! when `andy_lend.enabled` is set. Their body is buffered so it can go to each
//! local server in turn; the edge sees it only after every local server answered
//! exhausted. Each request tries local servers first, so the first local account to
//! recover takes the next request back.

pub mod credentials;
mod edge;
pub mod tier;

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, request};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Incoming;

use crate::{
    config::{AndyLend, Config},
    failover,
    proxy::{Attempt, Body, BoxError, Connection, Proxy, attempt, full, strip_hop_headers},
};
use credentials::Credentials;
use tier::{Hold, Switch, Tier, Tiers, Verdict};

const PATHS: [&str; 2] = ["/v1/messages", "/v1/messages/count_tokens"];
/// Above Anthropic's own 32 MB request limit, so the API rather than the router
/// refuses an oversized request.
const MAX_BODY: usize = 40 << 20;
/// A local exhaustion answer is a short JSON error.
const MAX_LOCAL_ANSWER: usize = 1 << 20;
/// Credentials are re-read this often, so a new block applies without a restart.
const RELOAD: Duration = Duration::from_secs(60);
/// After a failed load (an unmounted volume, a missing Keychain item) wait this long.
const RETRY_LOAD: Duration = Duration::from_secs(30);

enum Cache {
    Empty,
    Loaded(Arc<Credentials>, Instant),
    Failed(String, Instant),
}

pub struct Lender {
    config: Option<AndyLend>,
    tiers: Mutex<Tiers>,
    cache: Mutex<Cache>,
}

impl Lender {
    pub fn new(config: &Config) -> Arc<Self> {
        let lend = config.andy_lend.enabled.then(|| config.andy_lend.clone());
        Arc::new(Self {
            tiers: Mutex::new(Tiers::new(config.andy_lend.max_requests_per_minute)),
            config: lend,
            cache: Mutex::new(Cache::Empty),
        })
    }

    /// Whether this request takes the buffered path that can fall back to the pool.
    pub fn takes(&self, request: &Request<Body>) -> bool {
        self.config.is_some()
            && request.method() == Method::POST
            && PATHS.contains(&request.uri().path())
            && !crate::websocket::is_upgrade(request)
    }

    fn tiers(&self) -> std::sync::MutexGuard<'_, Tiers> {
        self.tiers.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Reads the block from its file or Keychain item, at most every `RELOAD`, and
    /// after a failure at most every `RETRY_LOAD`. Errors never contain a secret.
    pub async fn credentials(&self) -> Result<Arc<Credentials>, String> {
        let Some(config) = &self.config else {
            return Err("andy_lend is disabled".into());
        };
        {
            let cache = self.cache.lock().unwrap();
            match &*cache {
                Cache::Loaded(credentials, at) if at.elapsed() < RELOAD => return Ok(credentials.clone()),
                Cache::Failed(error, at) if at.elapsed() < RETRY_LOAD => return Err(error.clone()),
                _ => {}
            }
        }
        let config = config.clone();
        let loaded = tokio::task::spawn_blocking(move || load(&config))
            .await
            .map_err(|error| error.to_string())
            .and_then(|result| result.map_err(|error| format!("{error:#}")));
        let mut cache = self.cache.lock().unwrap();
        match loaded {
            Ok(credentials) => {
                let credentials = Arc::new(credentials);
                match &*cache {
                    Cache::Loaded(previous, _) if previous.same(&credentials) => {}
                    Cache::Loaded(..) => {
                        tracing::info!(edge = %credentials.origin(), "Andy lend credentials changed");
                        // A refusal was about the old block.
                        self.tiers().clear_refusal();
                    }
                    _ => tracing::info!(edge = %credentials.origin(), "Andy lend credentials loaded"),
                }
                *cache = Cache::Loaded(credentials.clone(), Instant::now());
                Ok(credentials)
            }
            Err(error) => {
                tracing::warn!("Andy lend credentials unavailable: {error}");
                *cache = Cache::Failed(error.clone(), Instant::now());
                Err(error)
            }
        }
    }

    fn credential_state(&self) -> String {
        match &*self.cache.lock().unwrap() {
            Cache::Empty => "not loaded".into(),
            Cache::Loaded(credentials, _) => format!("loaded for {}", credentials.origin()),
            Cache::Failed(error, _) => format!("unavailable: {error}"),
        }
    }

    pub fn status(&self) -> serde_json::Value {
        let tiers = self.tiers().status(Instant::now());
        let mut lend = serde_json::json!({ "enabled": self.config.is_some() });
        if self.config.is_some() {
            lend["credentials"] = self.credential_state().into();
            lend["parked_for_secs"] = tiers.lend_parked_for_secs.into();
            lend["refused_for_secs"] = tiers.lend_refused_for_secs.into();
            lend["requests_last_minute"] = tiers.lend_requests_last_minute.into();
            lend["requests_per_minute_limit"] = tiers.lend_requests_per_minute_limit.into();
            lend["served"] = tiers.lend_served.into();
        }
        serde_json::json!({ "serving": tiers.serving, "since": tiers.since, "andy_lend": lend })
    }

    /// One line for a status bar: which tier served the last Claude request.
    pub fn status_line(&self) -> String {
        if self.config.is_none() {
            return "claude: local (andy-lend off)\n".into();
        }
        let tiers = self.tiers().status(Instant::now());
        let mut line = match tiers.serving {
            Tier::Local => "claude: local".to_owned(),
            Tier::AndyLend => format!(
                "claude: andy-lend since {} (local accounts exhausted)",
                tiers.since.format("%H:%M:%S UTC")
            ),
        };
        if let Some(secs) = tiers.lend_parked_for_secs {
            line.push_str(&format!("; andy-lend pool parked {secs}s"));
        }
        if tiers.lend_refused_for_secs.is_some() {
            line.push_str("; andy-lend refused the token");
        }
        if let Cache::Failed(..) = &*self.cache.lock().unwrap() {
            line.push_str("; andy-lend credentials unavailable");
        }
        line.push('\n');
        line
    }

    /// Logs the startup state. Missing credentials do not stop the router: the
    /// Speechify volume may be mounted after it starts.
    pub async fn startup(self: Arc<Self>) {
        if let Some(config) = &self.config {
            tracing::info!(
                limit = config.max_requests_per_minute,
                "Andy lend fallback enabled for Claude messages"
            );
            let _ = self.credentials().await;
        }
    }

    fn announce(&self, switch: Switch, exhausted: &[String]) {
        let message = match switch {
            Switch::ToLend => {
                tracing::warn!(
                    exhausted = ?exhausted,
                    "Claude now served by Andy's pool: every local server answered exhausted"
                );
                "Claude Code is using Andy's pool: your accounts are used up"
            }
            Switch::BackToLocal => {
                tracing::warn!("Claude back on local accounts");
                "Claude Code is back on your own accounts"
            }
        };
        if self.config.as_ref().is_some_and(|c| c.notify) {
            notify(message);
        }
    }
}

/// Reads and parses the configured block.
pub fn load(config: &AndyLend) -> anyhow::Result<Credentials> {
    let block = match (&config.credentials_file, &config.credentials_keychain) {
        (Some(path), _) => credentials::read_file(path)?,
        (None, Some(service)) => credentials::read_keychain(service)?,
        (None, None) => anyhow::bail!("no credentials source configured"),
    };
    credentials::parse(&block)
}

/// Best effort; the message is a constant, never request data.
fn notify(message: &'static str) {
    let mut command = if cfg!(target_os = "macos") {
        let mut command = tokio::process::Command::new("/usr/bin/osascript");
        command.arg("-e").arg(format!(
            "display notification \"{message}\" with title \"Sub-Api-Proxy\""
        ));
        command
    } else {
        let mut command = tokio::process::Command::new("notify-send");
        command.args(["Sub-Api-Proxy", message]);
        command
    };
    command
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    match command.spawn() {
        Ok(mut child) => {
            tokio::spawn(async move {
                let _ = child.wait().await;
            });
        }
        Err(error) => tracing::debug!("desktop notification failed: {error}"),
    }
}

fn rebuild(parts: &request::Parts, body: Bytes) -> Request<Body> {
    let mut request = Request::builder()
        .method(parts.method.clone())
        .uri(parts.uri.clone())
        .version(parts.version)
        .body(full(body))
        .unwrap();
    *request.headers_mut() = parts.headers.clone();
    // The body is complete, so its length replaces any chunked framing.
    request.headers_mut().remove(http::header::TRANSFER_ENCODING);
    request
}

fn api_error(status: StatusCode, kind: &str, message: &str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(full(
            serde_json::json!({"type": "error", "error": {"type": kind, "message": message}}).to_string(),
        ))
        .unwrap()
}

/// The whole body, or `None` past `limit` bytes.
async fn read_bounded(mut body: Body, limit: usize) -> Result<Option<Bytes>, BoxError> {
    let mut out = bytes::BytesMut::new();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame?.into_data() {
            if out.len() + data.len() > limit {
                return Ok(None);
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(Some(out.freeze()))
}

/// Local servers in order; Andy's pool only once every one of them answered exhausted.
pub async fn forward(proxy: Proxy, request: Request<Body>) -> Response<Body> {
    let (parts, body) = request.into_parts();
    let label = format!("{} {}", parts.method, parts.uri.path());
    let body = match read_bounded(body, MAX_BODY).await {
        Ok(Some(body)) => body,
        Ok(None) => {
            return api_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_too_large",
                "Request exceeds the maximum allowed number of bytes.",
            );
        }
        Err(error) => {
            tracing::warn!("{label}: client body failed: {error}");
            return api_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "Request body was not received",
            );
        }
    };
    let mut exhausted = Vec::new();
    let mut local = None;
    let mut last_error = String::from("no server configured");
    for index in proxy.health.candidates() {
        let name = proxy.health.name(index).to_owned();
        match attempt(proxy.clone(), index, rebuild(&parts, body.clone())).await {
            Attempt::Unreachable(error, _) => last_error = error,
            Attempt::Answered(response) if tier::is_exhausted(response.status(), response.headers()) => {
                let (mut head, answer) = response.into_parts();
                // Re-sent from a buffer, which sets its own length.
                head.headers.remove(http::header::CONTENT_LENGTH);
                tracing::info!(server = %name, status = head.status.as_u16(), "{label}: local accounts exhausted");
                let answer = read_bounded(answer, MAX_LOCAL_ANSWER)
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                exhausted.push(name);
                local = Some((head, answer));
            }
            Attempt::Answered(response) => {
                if !response.status().is_server_error()
                    && let Some(switch) = proxy.lend.tiers().local_served()
                {
                    proxy.lend.announce(switch, &exhausted);
                }
                return response;
            }
        }
    }
    let Some((head, answer)) = local else {
        return failover::overloaded(&parts.method, parts.uri.path(), &last_error);
    };
    match borrow(&proxy, &parts, body, &exhausted, &label).await {
        Some(response) => response,
        None => Response::from_parts(head, full(answer)),
    }
}

/// The pool's response, or `None` when the client should get the local answer.
async fn borrow(
    proxy: &Proxy,
    parts: &request::Parts,
    body: Bytes,
    exhausted: &[String],
    label: &str,
) -> Option<Response<Body>> {
    let lender = &proxy.lend;
    let credentials = lender.credentials().await.ok()?;
    if let Err(hold) = lender.tiers().admit(Instant::now()) {
        let why = match hold {
            Hold::Parked(left) => format!("Andy's pool is parked for {}s more", left.as_secs().max(1)),
            Hold::Refused(left) => format!("the edge refused the token; next try in {}s", left.as_secs().max(1)),
            Hold::Throttled(left) => format!("lend budget spent; next slot in {}s", left.as_secs().max(1)),
        };
        tracing::info!("{label}: local accounts exhausted and {why}");
        return None;
    }
    let (response, connection) = match edge::send(&credentials, edge::request(&credentials, parts, body)).await {
        Ok(sent) => sent,
        Err(error) => {
            tracing::warn!(edge = %credentials.origin(), "{label}: Andy lend edge failed: {error:#}");
            return None;
        }
    };
    let status = response.status();
    let retry_after = tier::retry_after(response.headers());
    let verdict = lender.tiers().answered(Instant::now(), status, retry_after);
    match verdict {
        Verdict::Serve(switch) => {
            if let Some(switch) = switch {
                lender.announce(switch, exhausted);
            }
            tracing::info!(status = status.as_u16(), "{label}: served by Andy's pool");
            let (mut head, body) = response.into_parts();
            strip_hop_headers(&mut head.headers);
            Some(Response::from_parts(head, held(body, connection)))
        }
        Verdict::Decline => {
            match status.as_u16() {
                429 => tracing::warn!(
                    retry_after_secs = retry_after.map(|d| d.as_secs()),
                    "{label}: Andy's pool is fully parked; returning the local answer"
                ),
                401 | 403 => tracing::error!(
                    status = status.as_u16(),
                    "{label}: Andy lend edge refused the token or Access key; not tried again for 10 minutes \
                     or until the credentials change. Ask the factory operator for a new block"
                ),
                _ => tracing::warn!(
                    status = status.as_u16(),
                    "{label}: Andy lend edge failed; returning the local answer"
                ),
            }
            None
        }
    }
}

/// The edge's body, holding its connection open until the stream ends.
fn held(body: Incoming, connection: Connection) -> Body {
    let stream = futures_util::stream::unfold(Some((body, connection)), |state| async move {
        let (mut body, connection) = state?;
        match body.frame().await? {
            Ok(frame) => Some((Ok(frame), Some((body, connection)))),
            Err(error) => Some((Err(std::io::Error::other(error)), None)),
        }
    });
    StreamBody::new(stream)
        .map_err(|error| -> BoxError { Box::new(error) })
        .boxed_unsync()
}
