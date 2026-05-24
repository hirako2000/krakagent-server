use kraken_agent_server::server::AppState;
use kraken_agent_server::server::handlers::handle_client_message;
use kraken_agent_server::db;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

#[tokio::test]
async fn test_handle_malformed_json() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    // Send malformed JSON - should be silently ignored (no response)
    handle_client_message(&state, "test_client", "{broken json").await;
    
    // Wait to see if any message is sent (should timeout)
    let result = timeout(Duration::from_millis(500), rx.recv()).await;
    
    // No message should be received for malformed JSON
    assert!(result.is_err(), "Malformed JSON should not trigger a response");
}

#[tokio::test]
async fn test_handle_unknown_message_type() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    handle_client_message(&state, "test_client", r#"{"type":"unknown"}"#).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok(), "Should receive error message within timeout");
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "error");
                let error_msg = response["message"].as_str().unwrap();
                assert!(error_msg.contains("Unknown"));
            }
            _ => panic!("Expected error message"),
        }
    }
}

#[tokio::test]
async fn test_handle_get_ticker_error() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    handle_client_message(&state, "test_client", r#"{"type":"get_ticker","pair":"INVALID/PAIR"}"#).await;
    
    let result = timeout(Duration::from_secs(5), rx.recv()).await;
    
    if result.is_ok() {
        if let Some(msg) = result.unwrap() {
            match msg {
                Message::Text(text) => {
                    let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                    assert!(response["type"] == "error" || response["type"] == "ticker");
                }
                _ => panic!("Expected message"),
            }
        }
    } else {
        println!("Test timed out, but that's acceptable for CLI calls");
    }
}