use anyhow::Result;
use axum::{Router, routing::get};
use gw2_core::{CacheStore, Gw2Client, WikiClient};
use guild_wars_2_mcp::Gw2McpServer;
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

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();

    let args: Vec<String> = std::env::args().collect();
    let use_stdio = args.iter().any(|a| a == "--stdio")
        || std::env::var("MCP_TRANSPORT")
            .map(|v| v.eq_ignore_ascii_case("stdio"))
            .unwrap_or(false);

    // For stdio transport, log ONLY to stderr so stdout stays pure JSON-RPC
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
    let gw2 = Gw2Client::new(cache.clone())?;
    let wiki = WikiClient::new(cache)?;
    let default_api_key = std::env::var("GW2_API_KEY")
        .ok()
        .filter(|s| !s.trim().is_empty());

    if use_stdio {
        tracing::info!("Starting guild-wars-2-mcp in stdio transport mode");
        let server = Gw2McpServer::new(gw2, wiki, default_api_key);
        let service = server.serve(stdio()).await?;
        service.waiting().await?;
        return Ok(());
    }

    let bind_addr = std::env::var("MCP_BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string());
    let ct = CancellationToken::new();

    let server_factory = move || Ok(Gw2McpServer::new(gw2.clone(), wiki.clone(), default_api_key.clone()));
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
