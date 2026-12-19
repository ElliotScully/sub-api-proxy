//! One request to Andy's lend edge: the borrower's token and the Access bot key go
//! out, the client's own credentials never do.

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use bytes::Bytes;
use http::{HeaderMap, HeaderName, Request, Response, header, request};
use hyper::body::Incoming;
use tokio::net::TcpStream;

use super::credentials::Credentials;
use crate::proxy::{Body, Connection, full, handshake, strip_hop_headers};

/// TCP and TLS setup to the edge, which is across the internet rather than the tailnet.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Headers that carry the client's identity or credentials, or that only the
/// router's own hop should set. The edge drops most of these too; not sending them
/// keeps Elliot's own login off the wire entirely.
const DROPPED: &[&str] = &[
    "authorization",
    "x-api-key",
    "cookie",
    "host",
    "content-length",
    "forwarded",
    "x-real-ip",
    "true-client-ip",
    "cdn-loop",
    sap_core::health::CLIENT_HOST_HEADER,
];
const DROPPED_PREFIXES: &[&str] = &["cf-", "x-forwarded-", "proxy-", "x-factory-"];

fn dropped(name: &HeaderName) -> bool {
    let name = name.as_str();
    DROPPED.contains(&name) || DROPPED_PREFIXES.iter().any(|prefix| name.starts_with(prefix))
}

/// The client's request, retargeted at `<edge>/claude/v1/...` with the body unchanged.
pub fn request(credentials: &Credentials, parts: &request::Parts, body: Bytes) -> Request<Body> {
    let mut source = parts.headers.clone();
    strip_hop_headers(&mut source);
    let mut headers = HeaderMap::with_capacity(source.len() + 5);
    for (name, value) in &source {
        if !dropped(name) {
            headers.append(name.clone(), value.clone());
        }
    }
    headers.insert(header::HOST, credentials.authority.parse().unwrap());
    headers.insert(header::AUTHORIZATION, credentials.authorization.clone());
    headers.insert("cf-access-client-id", credentials.access_id.clone());
    headers.insert("cf-access-client-secret", credentials.access_secret.clone());
    headers.insert(header::CONTENT_LENGTH, body.len().into());
    let target = parts.uri.path_and_query().map_or("/", |p| p.as_str());
    let mut request = Request::builder()
        .method(parts.method.clone())
        .uri(format!("{}{target}", credentials.prefix))
        .version(http::Version::HTTP_11)
        .body(full(body))
        .unwrap();
    *request.headers_mut() = headers;
    request
}

fn tls() -> Arc<rustls::ClientConfig> {
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            let mut config =
                rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                    .with_safe_default_protocol_versions()
                    .expect("ring supports the default TLS versions")
                    .with_root_certificates(roots)
                    .with_no_client_auth();
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
            Arc::new(config)
        })
        .clone()
}

/// Sends one request; the returned connection must outlive the response body.
pub async fn send(
    credentials: &Credentials,
    request: Request<Body>,
) -> anyhow::Result<(Response<Incoming>, Connection)> {
    let mut connection = tokio::time::timeout(CONNECT_TIMEOUT, async {
        let tcp = TcpStream::connect((credentials.host.as_str(), credentials.port)).await?;
        tcp.set_nodelay(true)?;
        if !credentials.tls {
            return handshake(tcp).await;
        }
        let name = rustls::pki_types::ServerName::try_from(credentials.host.clone())?;
        let stream = tokio_rustls::TlsConnector::from(tls()).connect(name, tcp).await?;
        handshake(stream).await
    })
    .await
    .map_err(|_| anyhow::anyhow!("no connection within {CONNECT_TIMEOUT:?}"))??;
    let response = connection.sender.send_request(request).await?;
    Ok((response, connection))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn swaps_credentials_and_keeps_the_rest() {
        let credentials = super::super::credentials::parse(
            "export ANTHROPIC_BASE_URL='https://andy.example.dev/claude'\n\
             export ANTHROPIC_AUTH_TOKEN='andy_lend_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'\n\
             export ANTHROPIC_CUSTOM_HEADERS=$'CF-Access-Client-Id: id\\nCF-Access-Client-Secret: secret'",
        )
        .unwrap();
        let (parts, ()) = Request::post("/v1/messages?beta=true")
            .header("authorization", "Bearer sk-ant-oat01-own-login")
            .header("x-api-key", "own-key")
            .header("cookie", "a=b")
            .header("cf-connecting-ip", "1.2.3.4")
            .header("x-forwarded-for", "1.2.3.4")
            .header("x-sap-client-host", "Scythe")
            .header("connection", "keep-alive, x-hop")
            .header("x-hop", "1")
            .header("anthropic-beta", "claude-code-20250219")
            .header("anthropic-version", "2023-06-01")
            .header("x-claude-code-session-id", "0d4f2d6e-6f0c-4f6b-9a39-1f1f2f3f4f5f")
            .header("accept", "text/event-stream")
            .body(())
            .unwrap()
            .into_parts();
        let request = request(&credentials, &parts, Bytes::from_static(b"{\"model\":\"m\"}"));
        assert_eq!(request.uri(), "/claude/v1/messages?beta=true");
        let headers = request.headers();
        assert_eq!(headers["host"], "andy.example.dev");
        assert_eq!(
            headers["authorization"],
            "Bearer andy_lend_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        );
        assert_eq!(headers["cf-access-client-id"], "id");
        assert_eq!(headers["cf-access-client-secret"], "secret");
        assert_eq!(headers["content-length"], "13");
        for gone in [
            "x-api-key",
            "cookie",
            "cf-connecting-ip",
            "x-forwarded-for",
            "x-sap-client-host",
            "connection",
            "x-hop",
        ] {
            assert!(!headers.contains_key(gone), "{gone} was forwarded");
        }
        assert_eq!(headers.get_all("authorization").iter().count(), 1);
        for kept in [
            "anthropic-beta",
            "anthropic-version",
            "x-claude-code-session-id",
            "accept",
        ] {
            assert!(headers.contains_key(kept), "{kept} was dropped");
        }
    }
}
