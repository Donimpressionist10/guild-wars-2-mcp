use anyhow::{Result, bail};
use axum::{Router, routing::get};
use guild_wars_2_mcp::Gw2McpServer;
use gw2_core::{CacheStore, Gw2Client, ItemSyncScope};
use rmcp::{
    ServiceExt,
    transport::{
        stdio,
        streamable_http_server::{
            StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
        },
    },
};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CliMode {
    Http,
    Stdio,
    SyncItems(ItemSyncScope),
}

fn parse_cli_mode(args: &[String], mcp_transport_env: Option<&str>) -> Result<CliMode> {
    let mut use_stdio = mcp_transport_env
        .map(|v| v.eq_ignore_ascii_case("stdio"))
        .unwrap_or(false);

    for arg in args.iter().skip(1) {
        if arg == "--sync-items" || arg == "--sync-items=all" {
            return Ok(CliMode::SyncItems(ItemSyncScope::All));
        }
        if arg == "--sync-items=tradable" {
            return Ok(CliMode::SyncItems(ItemSyncScope::Tradable));
        }
        if let Some(value) = arg.strip_prefix("--sync-items=") {
            bail!(
                "Unsupported --sync-items value '{value}'. Expected 'all' or 'tradable'."
            );
        }
        if arg == "--stdio" {
            use_stdio = true;
        }
    }

    if use_stdio {
        Ok(CliMode::Stdio)
    } else {
        Ok(CliMode::Http)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();

    let args: Vec<String> = std::env::args().collect();
    let transport_env = std::env::var("MCP_TRANSPORT").ok();
    let mode = parse_cli_mode(&args, transport_env.as_deref())?;

    // Log ONLY to stderr so stdout stays pure JSON-RPC in stdio mode (and clean JSON in sync mode)
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "guild_wars_2_mcp=info,gw2_core=info".into()),
        )
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .init();

    let cache_db_url = std::env::var("CACHE_DATABASE_URL")
        .unwrap_or_else(|_| "sqlite://data/gw2_cache.db?mode=rwc".to_string());
    let cache = CacheStore::connect(&cache_db_url).await?;
    let gw2 = Gw2Client::new(cache)?;

    if let CliMode::SyncItems(scope) = mode {
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                tracing::info!("Received Ctrl+C; stopping item sync after current batch...");
                let _ = shutdown_tx.send(true);
            }
        });

        let report = gw2.sync_items(scope, Some(shutdown_rx)).await?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }

    let default_api_key = std::env::var("GW2_API_KEY")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    if mode == CliMode::Stdio {
        tracing::info!("Starting guild-wars-2-mcp in stdio transport mode");
        let server = Gw2McpServer::new(gw2, default_api_key);
        let service = server.serve(stdio()).await?;
        service.waiting().await?;
        return Ok(());
    }

    let bind_addr = std::env::var("MCP_BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string());
    let ct = CancellationToken::new();

    let server_factory = move || Ok(Gw2McpServer::new(gw2.clone(), default_api_key.clone()));
    let config = StreamableHttpServerConfig::default().with_cancellation_token(ct.child_token());

    let mcp_service = StreamableHttpService::new(
        server_factory,
        Arc::new(LocalSessionManager::default()),
        config,
    );

    let router = Router::new()
        .route("/health", get(|| async { "ok" }))
        .nest_service("/mcp", mcp_service);

    let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
    tracing::info!("guild-wars-2-mcp Streamable HTTP server listening on http://{bind_addr}/mcp");

    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("Shutting down guild-wars-2-mcp...");
            ct.cancel();
        })
        .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn test_parse_cli_mode_defaults_to_http() {
        assert_eq!(parse_cli_mode(&args(&["guild-wars-2-mcp"]), None).unwrap(), CliMode::Http);
    }

    #[test]
    fn test_parse_cli_mode_stdio_flag_and_env() {
        assert_eq!(
            parse_cli_mode(&args(&["guild-wars-2-mcp", "--stdio"]), None).unwrap(),
            CliMode::Stdio
        );
        assert_eq!(
            parse_cli_mode(&args(&["guild-wars-2-mcp"]), Some("stdio")).unwrap(),
            CliMode::Stdio
        );
    }

    #[test]
    fn test_parse_cli_mode_sync_items() {
        assert_eq!(
            parse_cli_mode(&args(&["guild-wars-2-mcp", "--sync-items"]), None).unwrap(),
            CliMode::SyncItems(ItemSyncScope::All)
        );
        assert_eq!(
            parse_cli_mode(&args(&["guild-wars-2-mcp", "--sync-items=all"]), None).unwrap(),
            CliMode::SyncItems(ItemSyncScope::All)
        );
        assert_eq!(
            parse_cli_mode(&args(&["guild-wars-2-mcp", "--sync-items=tradable"]), None).unwrap(),
            CliMode::SyncItems(ItemSyncScope::Tradable)
        );
        // --sync-items takes precedence even if MCP_TRANSPORT=stdio is set in .env
        assert_eq!(
            parse_cli_mode(&args(&["guild-wars-2-mcp", "--sync-items=tradable"]), Some("stdio"))
                .unwrap(),
            CliMode::SyncItems(ItemSyncScope::Tradable)
        );
    }

    #[test]
    fn test_parse_cli_mode_invalid_sync_scope() {
        let err = parse_cli_mode(&args(&["guild-wars-2-mcp", "--sync-items=invalid"]), None)
            .unwrap_err();
        assert!(err.to_string().contains("Unsupported --sync-items value"));
    }
}
