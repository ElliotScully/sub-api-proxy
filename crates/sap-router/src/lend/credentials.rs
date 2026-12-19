//! The lend block `factoryctl claude-lend issue <email>` prints, and where it is kept.
//!
//! ```text
//! export ANTHROPIC_BASE_URL='https://<factory edge origin>/claude'
//! export ANTHROPIC_AUTH_TOKEN='andy_lend_…'
//! export ANTHROPIC_CUSTOM_HEADERS=$'CF-Access-Client-Id: …\nCF-Access-Client-Secret: …'
//! ```
//!
//! Errors name the variable at fault and never echo a value.

use std::{path::Path, process::Command};

use anyhow::{Context, Result, bail, ensure};
use http::{HeaderValue, Uri};

/// Keychain service used when the configuration does not name one.
pub const DEFAULT_SERVICE: &str = "io.sub-api-proxy.andy-lend";
const KEYCHAIN_ACCOUNT: &str = "andy-lend";

/// Where to reach the edge and what to present to it. `Debug` shows no secret.
pub struct Credentials {
    pub tls: bool,
    pub host: String,
    pub port: u16,
    /// `Host` header value.
    pub authority: String,
    /// Path the edge serves Claude under, without a trailing slash (`/claude`).
    pub prefix: String,
    pub authorization: HeaderValue,
    pub access_id: HeaderValue,
    pub access_secret: HeaderValue,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Credentials({})", self.origin())
    }
}

impl Credentials {
    /// Whether `other` presents the same edge and secrets.
    pub fn same(&self, other: &Self) -> bool {
        self.origin() == other.origin()
            && self.authorization == other.authorization
            && self.access_id == other.access_id
            && self.access_secret == other.access_secret
    }

    /// The edge's base URL, which is not secret.
    pub fn origin(&self) -> String {
        format!(
            "{}://{}{}",
            if self.tls { "https" } else { "http" },
            self.authority,
            self.prefix
        )
    }
}

/// Strips `export`, then one level of shell quoting: `'…'`, `"…"` or `$'…'`.
fn assignment(line: &str) -> Option<(&str, String)> {
    let line = line.trim();
    let line = line.strip_prefix("export ").unwrap_or(line).trim_start();
    let (name, raw) = line.split_once('=')?;
    let value = if let Some(inner) = raw.strip_prefix("$'").and_then(|r| r.strip_suffix('\'')) {
        let mut out = String::new();
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c != '\\' {
                out.push(c);
                continue;
            }
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some(other) => out.push(other),
                None => out.push('\\'),
            }
        }
        out
    } else if let Some(inner) = raw
        .strip_prefix('\'')
        .and_then(|r| r.strip_suffix('\''))
        .or_else(|| raw.strip_prefix('"').and_then(|r| r.strip_suffix('"')))
    {
        inner.to_owned()
    } else {
        raw.to_owned()
    };
    Some((name.trim(), value))
}

fn sensitive(name: &str, value: &str) -> Result<HeaderValue> {
    let mut value = HeaderValue::from_str(value).map_err(|_| anyhow::anyhow!("{name} is not a valid header value"))?;
    value.set_sensitive(true);
    Ok(value)
}

/// Same character rule the edge applies to the bot key's parts.
fn key_part(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub fn parse(block: &str) -> Result<Credentials> {
    let (mut base, mut token, mut headers) = (None, None, None);
    for line in block.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let Some((name, value)) = assignment(trimmed) else {
            bail!("lend block has a line that is not NAME=value");
        };
        match name {
            "ANTHROPIC_BASE_URL" => base = Some(value),
            "ANTHROPIC_AUTH_TOKEN" => token = Some(value),
            "ANTHROPIC_CUSTOM_HEADERS" => headers = Some(value),
            _ => {}
        }
    }
    let base = base.context("lend block has no ANTHROPIC_BASE_URL")?;
    let token = token.context("lend block has no ANTHROPIC_AUTH_TOKEN")?;
    let headers = headers.context("lend block has no ANTHROPIC_CUSTOM_HEADERS")?;

    let url = url::Url::parse(&base).context("ANTHROPIC_BASE_URL is not a URL")?;
    let host = url.host_str().context("ANTHROPIC_BASE_URL has no host")?.to_owned();
    let loopback = matches!(url.host(), Some(url::Host::Domain("localhost")))
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    // Plain HTTP only reaches a local fake edge; the real one is HTTPS behind Access.
    ensure!(
        url.scheme() == "https" || (url.scheme() == "http" && loopback),
        "ANTHROPIC_BASE_URL must be https"
    );
    ensure!(
        url.username().is_empty() && url.password().is_none() && url.query().is_none() && url.fragment().is_none(),
        "ANTHROPIC_BASE_URL must have no credentials, query or fragment"
    );
    let port = url.port_or_known_default().context("ANTHROPIC_BASE_URL has no port")?;
    let authority: Uri = base.parse().context("ANTHROPIC_BASE_URL is not a URL")?;
    let authority = authority
        .authority()
        .context("ANTHROPIC_BASE_URL has no host")?
        .to_string();

    let rest = token.strip_prefix("andy_lend_");
    ensure!(
        rest.is_some_and(|rest| rest.len() == 43
            && rest
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')),
        "ANTHROPIC_AUTH_TOKEN is not an andy_lend_ token"
    );

    let (mut id, mut secret) = (None, None);
    for line in headers.lines().filter(|line| !line.trim().is_empty()) {
        let (name, value) = line
            .split_once(':')
            .context("ANTHROPIC_CUSTOM_HEADERS has a line that is not Name: value")?;
        match name.trim().to_ascii_lowercase().as_str() {
            "cf-access-client-id" => id = Some(value.trim().to_owned()),
            "cf-access-client-secret" => secret = Some(value.trim().to_owned()),
            _ => bail!("ANTHROPIC_CUSTOM_HEADERS holds a header other than the two Access headers"),
        }
    }
    let id = id.context("ANTHROPIC_CUSTOM_HEADERS has no CF-Access-Client-Id")?;
    let secret = secret.context("ANTHROPIC_CUSTOM_HEADERS has no CF-Access-Client-Secret")?;
    ensure!(
        key_part(&id) && key_part(&secret),
        "the Access client id and secret must be letters, digits, dots, dashes or underscores"
    );

    Ok(Credentials {
        tls: url.scheme() == "https",
        host: host.trim_matches(['[', ']']).to_owned(),
        port,
        authority,
        prefix: url.path().trim_end_matches('/').to_owned(),
        authorization: sensitive("ANTHROPIC_AUTH_TOKEN", &format!("Bearer {token}"))?,
        access_id: sensitive("CF-Access-Client-Id", &id)?,
        access_secret: sensitive("CF-Access-Client-Secret", &secret)?,
    })
}

/// Reads the block from a file that only its owner can read.
pub fn read_file(path: &Path) -> Result<String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(path)
            .with_context(|| format!("read {}", path.display()))?
            .permissions()
            .mode();
        ensure!(
            mode & 0o077 == 0,
            "{} is readable by other users; run chmod 600 on it",
            path.display()
        );
    }
    std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))
}

pub fn check_service(service: &str) -> Result<()> {
    ensure!(
        key_part(service),
        "andy_lend.credentials_keychain must be letters, digits, dots, dashes or underscores"
    );
    Ok(())
}

/// `security -w` prints a password holding a newline as hex.
fn unhex(text: &str) -> Option<String> {
    if text.is_empty() || !text.len().is_multiple_of(2) || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let bytes: Option<Vec<u8>> = (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).ok())
        .collect();
    String::from_utf8(bytes?).ok()
}

pub fn read_keychain(service: &str) -> Result<String> {
    check_service(service)?;
    let output = Command::new("/usr/bin/security")
        .args(["find-generic-password", "-s", service, "-a", KEYCHAIN_ACCOUNT, "-w"])
        .output()
        .context("run /usr/bin/security")?;
    ensure!(
        output.status.success(),
        "no Keychain item for service {service}; run sap-router lend-import-keychain"
    );
    let text = String::from_utf8(output.stdout).context("Keychain item is not text")?;
    let text = text.trim_end_matches('\n');
    Ok(unhex(text).unwrap_or_else(|| text.to_owned()))
}

/// Stores the block without putting it on any command line: `security -i` reads
/// its command, with the block hex-encoded, from stdin.
pub fn store_keychain(service: &str, block: &str) -> Result<()> {
    use std::io::Write;
    check_service(service)?;
    let hex: String = block.bytes().map(|b| format!("{b:02x}")).collect();
    let mut child = Command::new("/usr/bin/security")
        .arg("-i")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .spawn()
        .context("run /usr/bin/security")?;
    let mut stdin = child.stdin.take().context("security stdin")?;
    writeln!(
        stdin,
        "add-generic-password -U -s {service} -a {KEYCHAIN_ACCOUNT} -X {hex}"
    )?;
    drop(stdin);
    ensure!(child.wait()?.success(), "security could not store the Keychain item");
    // `security -i` reports success even when its command fails; read it back.
    ensure!(
        read_keychain(service)? == block,
        "the Keychain item did not read back as stored"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: &str = "andy_lend_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    fn block(base: &str, token: &str) -> String {
        format!(
            "export ANTHROPIC_BASE_URL='{base}'\nexport ANTHROPIC_AUTH_TOKEN='{token}'\n\
             export ANTHROPIC_CUSTOM_HEADERS=$'CF-Access-Client-Id: abc.access\\nCF-Access-Client-Secret: s3cr3t-value'\n"
        )
    }

    #[test]
    fn parses_the_issued_block() {
        let credentials = parse(&block("https://andy.example.dev/claude", TOKEN)).unwrap();
        assert!(credentials.tls);
        assert_eq!(credentials.host, "andy.example.dev");
        assert_eq!(credentials.port, 443);
        assert_eq!(credentials.authority, "andy.example.dev");
        assert_eq!(credentials.prefix, "/claude");
        assert_eq!(credentials.authorization, format!("Bearer {TOKEN}").as_str());
        assert!(credentials.authorization.is_sensitive());
        assert_eq!(credentials.access_id, "abc.access");
        assert_eq!(credentials.access_secret, "s3cr3t-value");
        assert_eq!(
            format!("{credentials:?}"),
            "Credentials(https://andy.example.dev/claude)"
        );
    }

    #[test]
    fn refuses_bad_blocks_without_echoing_secrets() {
        for (bad, why) in [
            (block("http://andy.example.dev/claude", TOKEN), "must be https"),
            (
                block("https://andy.example.dev/claude", "andy_lend_short"),
                "not an andy_lend_",
            ),
            (
                block("https://andy.example.dev/claude?x=1", TOKEN),
                "no credentials, query",
            ),
            (
                block("https://andy.example.dev/claude", TOKEN).replace("CF-Access-Client-Secret", "X-Other"),
                "other than",
            ),
            (
                format!("export ANTHROPIC_BASE_URL='https://a.dev/claude'\nexport ANTHROPIC_AUTH_TOKEN='{TOKEN}'"),
                "no ANTHROPIC_CUSTOM_HEADERS",
            ),
        ] {
            let error = parse(&bad).unwrap_err().to_string();
            assert!(error.contains(why), "{error}");
            assert!(!error.contains("s3cr3t") && !error.contains("AAAA"), "{error}");
        }
    }

    #[test]
    fn loopback_http_is_allowed_for_a_local_fake() {
        let credentials = parse(&block("http://127.0.0.1:9000/claude/", TOKEN)).unwrap();
        assert!(!credentials.tls);
        assert_eq!((credentials.host.as_str(), credentials.port), ("127.0.0.1", 9000));
        assert_eq!(credentials.prefix, "/claude");
    }

    #[test]
    fn keychain_hex_output_decodes() {
        assert_eq!(unhex("6c690a6e65").as_deref(), Some("li\nne"));
        assert_eq!(unhex("export X=1"), None);
    }
}
