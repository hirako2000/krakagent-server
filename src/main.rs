use kraken_agent_server::config::Config;
use kraken_agent_server::db;
use kraken_agent_server::db::{StrategyRepository, ExecutionLogService};
use kraken_agent_server::server::{AppState, WebSocketServer};
use kraken_agent_server::server::start_ticker_broadcaster;
use std::sync::Arc;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    
    log::info!("Starting Kraken Agent Server");
    
    let config = Config::from_env()?;

    // Initialize database
    let pool = db::create_pool("strategies.db").await?;
    log::info!("Database initialized");
    
    // Create repositories and services
    let strategy_repo = Arc::new(StrategyRepository::new(pool.clone()));
    let log_service = ExecutionLogService::new(pool.clone(), strategy_repo);
    
    // Create llm config
    let llm_config = config.llm_config();


    // Create AppState with database pool and llm
    let state = Arc::new(AppState::new(pool, llm_config).await);
    
    // Start execution log service (listens to broadcast events)
    log_service.start_listening(state.event_tx.clone()).await;
    
    // Start event forwarding for WebSocket clients
    state.start_event_forwarding();
    
    // Start broadcaster for automatic ticker updates
    let broadcaster_state = Arc::clone(&state);
    let broadcaster_config = config.clone();
    tokio::spawn(async move {
        start_ticker_broadcaster(broadcaster_state, &broadcaster_config).await;
    });
    
    let listener = TcpListener::bind(config.server_addr()).await?;
    log::info!("WebSocket server listening on {}", config.server_addr());
    
    WebSocketServer::new(Arc::clone(&state)).run(listener).await?;
    
    Ok(())
}