use std::io::Read;

use anyhow::Context;
use clap::Parser;
use sap_router::{
    config::{Cli, Command, Config},
    lend::credentials,
};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // launchd and systemd send stderr to the router log; RUST_LOG overrides the level.
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    match cli.command {
        None => {}
        Some(Command::LendImportKeychain { service }) => {
            let configured = Config::load(cli.config)
                .ok()
                .and_then(|c| c.andy_lend.credentials_keychain);
            let service = service
                .or(configured)
                .unwrap_or_else(|| credentials::DEFAULT_SERVICE.into());
            let mut block = String::new();
            std::io::stdin()
                .read_to_string(&mut block)
                .context("read the lend block from stdin")?;
            let parsed = credentials::parse(&block)?;
            credentials::store_keychain(&service, block.trim())?;
            println!(
                "Stored the lend block for {} in Keychain service {service}",
                parsed.origin()
            );
            return Ok(());
        }
        Some(Command::LendCheck) => {
            let config = Config::load(cli.config)?;
            anyhow::ensure!(config.andy_lend.enabled, "andy_lend.enabled is false in router.yaml");
            let parsed = sap_router::lend::load(&config.andy_lend)?;
            println!("Andy lend credentials parse; edge {}", parsed.origin());
            return Ok(());
        }
    }
    let config = Config::load(cli.config)?;
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    tracing::info!(
        listen = %config.listen,
        servers = ?config.servers.iter().map(|s| &s.name).collect::<Vec<_>>(),
        andy_lend = config.andy_lend.enabled,
        "sap-router {} started",
        env!("CARGO_PKG_VERSION")
    );
    sap_router::serve(config, listener, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}
