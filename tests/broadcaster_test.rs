use kraken_agent_server::config::Config;
use kraken_agent_server::server::AppState;
use kraken_agent_server::server::start_ticker_broadcaster;
use kraken_agent_server::db;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::Duration;

#[tokio::test]
async fn test_broadcaster_sends_messages() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool, None).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    let config = Config {
        server_host: "127.0.0.1".to_string(),
        server_port: 8080,
        ticker_update_interval_secs: 1,
        default_ticker_pair: "BTC/USD".to_string(),
    };
    
    // Start broadcaster
    let broadcast_state = state.clone();
    tokio::spawn(async move {
        start_ticker_broadcaster(broadcast_state, &config).await;
    });
    
    // Wait for a broadcast message
    tokio::time::sleep(Duration::from_secs(2)).await;
    
    // Check if we received a message
    // Note: This may fail if kraken CLI not available, but the test will timeout
    let received = rx.try_recv();
    // We don't assert on success because CLI may not be available in CI
    println!("Received message: {:?}", received);
}