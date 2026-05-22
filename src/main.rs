use kraken_agent_server::config::Config;
use kraken_agent_server::server::{AppState, WebSocketServer};
use kraken_agent_server::server::start_ticker_broadcaster;
use std::sync::Arc;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    env_logger::init();
    log::info!("Starting Kraken Agent Server");
    
    let config = Config::from_env()?;
    let state = Arc::new(AppState::new());
    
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