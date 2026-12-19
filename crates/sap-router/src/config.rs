use std::{net::SocketAddr, path::PathBuf};

use anyhow::{Context, Result, bail};
use clap::Parser;
use http::{HeaderValue, Uri};
use serde::Deserialize;

#[derive(Parser)]
#[command(version, about = "Local streaming proxy with probe-driven server failover")]
pub struct Cli {
    /// YAML configuration; defaults to ~/.config/sub-api-proxy/router.yaml.
    #[arg(long, global = true)]
    pub config: Option<PathBuf>,
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(clap::Subcommand)]
pub enum Command {
    /// Load the configured Andy lend credentials and report whether they parse,
    /// without contacting the lend edge or printing any secret.
    LendCheck,
    /// macOS: read the block `factoryctl claude-lend issue` printed from stdin and
    /// store it in the login Keychain under `andy_lend.credentials_keychain`.
    LendImportKeychain {
        /// Keychain service name; defaults to the configured one, else the standard name.
        #[arg(long)]
        service: Option<String>,
    },
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    pub client_host: String,
    pub servers: Vec<Server>,
    pub probe_interval_ms: u64,
    pub probe_timeout_ms: u64,
    pub down_after_failures: u32,
    pub stable_secs: u64,
    pub connect_timeout_ms: u64,
    /// After its server is marked down, a response stream or websocket is cut only once
    /// it has also carried no data for this long. A missed probe does not mean the
    /// connection died, so a stream still delivering data finishes where it started.
    pub stream_stall_ms: u64,
    /// File holding the proxy's client key. When set, inference requests (`/v1/...`
    /// and `/backend-api/...`) carry this key instead of whatever credential the
    /// client sent, so a coding client can keep its own subscription login without
    /// that token leaving this machine. Management paths pass through unchanged.
    pub client_key_file: Option<PathBuf>,
    /// `Authorization: Bearer <key>` loaded from `client_key_file`.
    #[serde(skip)]
    pub client_auth: Option<HeaderValue>,
    /// The backup tier for Claude: Andy's pool through its lend edge. Off by default.
    pub andy_lend: AndyLend,
}

/// Andy software factory's Claude pool, borrowed through its lend edge only after
/// every local server has answered a Claude request as exhausted.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AndyLend {
    pub enabled: bool,
    /// The block `factoryctl claude-lend issue` printed, saved with mode 600. A
    /// relative path is resolved against the configuration file's directory.
    pub credentials_file: Option<PathBuf>,
    /// macOS: the Keychain service holding that block (`sap-router lend-import-keychain`).
    pub credentials_keychain: Option<String>,
    /// Lent requests allowed per rolling minute. The edge refuses past 600 a minute.
    pub max_requests_per_minute: u32,
    /// Desktop notification when Claude moves to the pool and when it comes back.
    pub notify: bool,
}

impl Default for AndyLend {
    fn default() -> Self {
        Self {
            enabled: false,
            credentials_file: None,
            credentials_keychain: None,
            max_requests_per_minute: 500,
            notify: true,
        }
    }
}

impl AndyLend {
    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        match (&self.credentials_file, &self.credentials_keychain) {
            (Some(_), None) => {}
            (None, Some(service)) => {
                if !cfg!(target_os = "macos") {
                    bail!("andy_lend.credentials_keychain is macOS only; use credentials_file");
                }
                crate::lend::credentials::check_service(service)?;
            }
            _ => bail!("andy_lend needs exactly one of credentials_file and credentials_keychain"),
        }
        if !(1..=600).contains(&self.max_requests_per_minute) {
            bail!("andy_lend.max_requests_per_minute must be between 1 and 600");
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Server {
    pub name: String,
    pub base_url: String,
    /// Browser-facing dashboard origins that issue logins on this server.
    #[serde(default)]
    pub oauth_origins: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:8317".parse().unwrap(),
            client_host: hostname(),
            servers: Vec::new(),
            probe_interval_ms: 1000,
            probe_timeout_ms: 1500,
            down_after_failures: 2,
            stable_secs: 30,
            connect_timeout_ms: 1000,
            stream_stall_ms: 30_000,
            client_key_file: None,
            client_auth: None,
            andy_lend: AndyLend::default(),
        }
    }
}

fn hostname() -> String {
    std::process::Command::new("hostname")
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|name| name.trim().to_owned())
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "localhost".into())
}

/// A sensitive `Authorization: Bearer` value for the client key.
pub fn bearer(key: &str) -> Result<HeaderValue> {
    if key.is_empty() {
        bail!("client key file is empty");
    }
    let mut value =
        HeaderValue::from_str(&format!("Bearer {key}")).context("client key is not a valid header value")?;
    value.set_sensitive(true);
    Ok(value)
}

impl Config {
    pub fn load(path: Option<PathBuf>) -> Result<Self> {
        let path = match path {
            Some(path) => path,
            None => PathBuf::from(std::env::var_os("HOME").context("HOME is unset; use --config")?)
                .join(".config/sub-api-proxy/router.yaml"),
        };
        let mut config: Self =
            serde_yaml_ng::from_slice(&std::fs::read(&path).with_context(|| format!("read {}", path.display()))?)?;
        if let Some(file) = &config.client_key_file {
            let file = path.parent().map_or_else(|| file.clone(), |dir| dir.join(file));
            let key = std::fs::read_to_string(&file).with_context(|| format!("read {}", file.display()))?;
            config.client_auth = Some(bearer(key.trim())?);
        }
        if let (Some(file), Some(dir)) = (&config.andy_lend.credentials_file, path.parent()) {
            config.andy_lend.credentials_file = Some(dir.join(file));
        }
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        HeaderValue::from_str(&self.client_host).context("invalid client_host header")?;
        if self.servers.is_empty() {
            bail!("servers must not be empty");
        }
        if self.probe_interval_ms == 0
            || self.probe_timeout_ms == 0
            || self.connect_timeout_ms == 0
            || self.down_after_failures == 0
        {
            bail!("probe/connect durations and down_after_failures must be positive");
        }
        let mut names = std::collections::HashSet::new();
        let mut origins = std::collections::HashMap::new();
        for server in &self.servers {
            let uri: Uri = server.base_url.parse().context("invalid server base_url")?;
            // ponytail: private-network HTTP servers only; add TLS with certificate verification
            // before accepting https URLs. Never silently downgrade a configured HTTPS endpoint.
            if uri.scheme_str() != Some("http")
                || uri.host().is_none()
                || uri.authority().is_some_and(|a| a.as_str().contains('@'))
                || uri.path_and_query().is_some_and(|p| p.as_str() != "/")
            {
                bail!("base_url must be an http:// authority without credentials, path or query");
            }
            for raw in std::iter::once(&server.base_url).chain(&server.oauth_origins) {
                let origin = url::Url::parse(raw).context("invalid OAuth dashboard origin")?;
                if !matches!(origin.scheme(), "http" | "https")
                    || origin.host_str().is_none()
                    || !origin.username().is_empty()
                    || origin.password().is_some()
                    || origin.path() != "/"
                    || origin.query().is_some()
                    || origin.fragment().is_some()
                {
                    bail!("oauth_origins must contain http(s) origins without credentials, paths or queries");
                }
                if let Some(previous) = origins.insert(origin.origin().ascii_serialization(), &server.name)
                    && previous != &server.name
                {
                    bail!("OAuth dashboard origins must identify exactly one server");
                }
            }
            if server.name.is_empty() || !names.insert(&server.name) {
                bail!("server names must be nonempty and unique");
            }
        }
        self.andy_lend.validate()
    }
}
