use photo_archive::{bootstrap, config::Config, routes};
use tokio::signal;

/// Embedded SQL migrations compiled from ./migrations at build time.
/// `Migrator::run` acquires a PostgreSQL advisory lock before applying
/// migrations, so concurrently starting replicas serialize safely.
static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!();

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // =========================================================================
    // 1. Early Environment Validation - Fail Fast
    // =========================================================================
    // Load and validate configuration before initializing anything else
    // This ensures we fail immediately if required env vars are missing
    let config = Config::load().map_err(|e| {
        eprintln!("Configuration error: {}", e);
        e
    })?;

    // =========================================================================
    // 2-4. Observability, Dependencies, and Application State
    // =========================================================================
    // Shared startup lives in service-core: telemetry + metrics, Redis, then
    // the optional S3/Kafka/PostgreSQL initializers, followed by AppState.
    // Every failure is fail-fast, preserving the historical startup order.
    let runtime = bootstrap::initialize(&config, env!("CARGO_PKG_NAME"), Some(&MIGRATOR)).await?;

    // =========================================================================
    // 4b. Install the app-level Discord runtime (disabled by default)
    // =========================================================================
    if let Some(discord_runtime) =
        photo_archive::discord::DiscordRuntime::from_config(&config.discord)?
    {
        tracing::info!(
            guild_id = %discord_runtime.config.guild_id,
            outbound_topic = %discord_runtime.config.outbound_topic,
            "Discord integration enabled"
        );
        runtime.state.install_extension(discord_runtime);
    } else {
        tracing::info!("Discord integration disabled");
    }

    // =========================================================================
    // 5. Create Router
    // =========================================================================
    let app = routes::create_router(runtime.state.clone());

    // =========================================================================
    // 6. Start HTTP Server
    // =========================================================================
    let addr = format!("{}:{}", config.server.host, config.server.port);
    tracing::info!(address = %addr, "Starting server");

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!("Server listening on {}", addr);

    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await?;

    // =========================================================================
    // 7. Graceful Shutdown
    // =========================================================================
    tracing::info!("Server shutting down");
    // Closes the PostgreSQL pool (when configured) and flushes telemetry.
    runtime.shutdown().await;

    Ok(())
}

/// Wait for shutdown signal (SIGTERM or SIGINT)
async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {
            tracing::info!("Received Ctrl+C signal");
        },
        _ = terminate => {
            tracing::info!("Received SIGTERM signal");
        },
    }
}
