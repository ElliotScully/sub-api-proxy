use anyhow::{Context, Result, ensure};
use clap::ValueEnum;
use serde_json::Value;
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use toml_edit::{DocumentMut, Item, value};

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum CodingClient {
    Claude,
    Codex,
}

pub fn settings_path(home: &Path, client: CodingClient) -> PathBuf {
    home.join(match client {
        CodingClient::Claude => ".claude/settings.json",
        CodingClient::Codex => ".codex/config.toml",
    })
}

/// Credential variables that switch Claude Code from its subscription login to key
/// mode, which drops the subscription betas, including the 1-hour prompt cache.
const CLAUDE_CREDENTIAL_VARS: [&str; 2] = ["ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_API_KEY"];

/// Claude Code keeps its own subscription login and only changes endpoint; the local
/// router swaps in the client key. Hint headers label request classes and compaction
/// (`docs/sub-api-proxy/validation.md`).
fn configure_claude(doc: &mut Value, router: &str) {
    let env = &mut doc["env"];
    env["ANTHROPIC_BASE_URL"] = router.trim_end_matches('/').into();
    env["CLAUDE_CODE_GATEWAY_HINT_HEADERS"] = "1".into();
    if let Some(env) = env.as_object_mut() {
        for var in CLAUDE_CREDENTIAL_VARS {
            env.remove(var);
        }
    }
}

/// The custom provider an earlier `sap setup codex` wrote; setup now removes it.
const LEGACY_CODEX_PROVIDER: &str = "sub-api-proxy";

/// Where Codex's built-in `openai` provider sends inference in ChatGPT mode.
fn codex_base_url(router: &str) -> String {
    format!("{}/backend-api/codex", router.trim_end_matches('/'))
}

/// Codex keeps its built-in `openai` provider and ChatGPT login and only changes the
/// inference endpoint, as Claude Code does with `ANTHROPIC_BASE_URL`. Responses (HTTP
/// and WebSocket), compaction and the model catalog go to the router, which swaps in
/// the client key; plugins, apps, usage and cloud tasks still reach ChatGPT under the
/// client's own login. A custom provider would turn those ChatGPT-only features off.
pub fn configure_codex(document: &mut DocumentMut, router: &str) -> Result<()> {
    match document.get("model_provider").map(|v| v.as_str()) {
        None | Some(Some("openai")) => {}
        Some(Some(LEGACY_CODEX_PROVIDER)) => {
            document.remove("model_provider");
        }
        Some(other) => anyhow::bail!(
            "model_provider is {}; only Codex's built-in openai provider can be routed through the proxy",
            other.map_or_else(|| "not a string".to_owned(), |name| format!("\"{name}\""))
        ),
    }
    if let Some(providers) = document.get_mut("model_providers") {
        let providers = providers
            .as_table_like_mut()
            .context("model_providers must be a TOML table")?;
        providers.remove(LEGACY_CODEX_PROVIDER);
        if providers.is_empty() {
            document.remove("model_providers");
        }
    }
    set_string(&mut document["openai_base_url"], codex_base_url(router));
    Ok(())
}

fn set_string(item: &mut Item, text: impl Into<String>) {
    let mut replacement = value(text.into());
    if let (Some(old), Some(new)) = (item.as_value(), replacement.as_value_mut()) {
        *new.decor_mut() = old.decor().clone();
    }
    *item = replacement;
}

/// Edits explicit paths only. Dry runs validate input without creating any files.
pub fn setup(path: &Path, client: CodingClient, router: &str, dry_run: bool) -> Result<Option<PathBuf>> {
    let original = match fs::read_to_string(path) {
        Ok(text) => Some(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let updated = match client {
        CodingClient::Claude => {
            let mut doc: Value = serde_json::from_str(original.as_deref().unwrap_or("{}"))?;
            ensure!(doc.is_object(), "Claude settings must be a JSON object");
            if doc.get("env").is_none() {
                doc["env"] = serde_json::json!({});
            }
            ensure!(doc["env"].is_object(), "Claude env must be a JSON object");
            configure_claude(&mut doc, router);
            format!("{}\n", serde_json::to_string_pretty(&doc)?)
        }
        CodingClient::Codex => {
            let mut doc: DocumentMut = original
                .as_deref()
                .unwrap_or("")
                .parse()
                .map_err(|_| anyhow::anyhow!("invalid Codex TOML settings"))?;
            configure_codex(&mut doc, router)?;
            doc.to_string()
        }
    };
    if dry_run {
        return Ok(None);
    }
    let parent = path.parent().context("settings path needs a parent")?;
    fs::create_dir_all(parent)?;
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let backup = path.with_file_name(format!(
        "{}.sap-backup-{stamp}.{}",
        path.file_name().context("missing filename")?.to_string_lossy(),
        if original.is_some() { "saved" } else { "absent" }
    ));
    // A marker records that undo must remove a newly created config.
    write_new(&backup, original.as_deref().unwrap_or("").as_bytes())?;
    atomic_write(path, updated.as_bytes())?;
    Ok(Some(backup))
}

fn write_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}
fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = tempfile::NamedTempFile::new_in(path.parent().context("missing parent")?)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    file.persist(path)?;
    Ok(())
}

pub fn undo(path: &Path, dry_run: bool) -> Result<PathBuf> {
    let prefix = format!(
        "{}.sap-backup-",
        path.file_name().context("missing filename")?.to_string_lossy()
    );
    let mut backups = fs::read_dir(path.parent().context("missing parent")?)?
        .collect::<std::io::Result<Vec<_>>>()?
        .into_iter()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name().is_some_and(|n| n.to_string_lossy().starts_with(&prefix))
                && matches!(p.extension().and_then(|s| s.to_str()), Some("saved" | "absent"))
        })
        .collect::<Vec<_>>();
    backups.sort();
    let backup = backups.pop().context("no setup backup found")?;
    if !dry_run {
        if backup.extension().is_some_and(|s| s == "absent") {
            if path.exists() {
                fs::remove_file(path)?;
            }
        } else {
            atomic_write(path, &fs::read(&backup)?)?;
        }
        fs::remove_file(&backup)?;
    }
    Ok(backup)
}

pub fn points_at_router(path: &Path, client: CodingClient, router: &str) -> Result<()> {
    let text = fs::read_to_string(path)?;
    match client {
        CodingClient::Claude => {
            let doc: Value = serde_json::from_str(&text)?;
            ensure!(
                doc["env"]["ANTHROPIC_BASE_URL"] == router.trim_end_matches('/'),
                "Claude base URL differs"
            );
            ensure!(
                doc["env"]["CLAUDE_CODE_GATEWAY_HINT_HEADERS"] == "1",
                "Claude gateway hint headers are off"
            );
            ensure!(
                CLAUDE_CREDENTIAL_VARS.iter().all(|v| doc["env"].get(v).is_none()),
                "a Claude credential variable is set; it replaces the subscription login"
            );
        }
        CodingClient::Codex => {
            let doc: DocumentMut = text
                .parse()
                .map_err(|_| anyhow::anyhow!("invalid Codex TOML settings"))?;
            ensure!(
                doc.get("model_provider").is_none_or(|v| v.as_str() == Some("openai")),
                "Codex uses a custom model_provider; openai_base_url applies only to the built-in openai provider"
            );
            ensure!(
                doc.get("openai_base_url").and_then(|v| v.as_str()) == Some(codex_base_url(router).as_str()),
                "Codex openai_base_url differs"
            );
        }
    }
    Ok(())
}
