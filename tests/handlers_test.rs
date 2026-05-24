use kraken_agent_server::server::AppState;
use kraken_agent_server::server::handlers::handle_client_message;
use kraken_agent_server::db;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

// Helper to suppress database logs during tests
fn init_test_logger() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Error)
        .is_test(true)
        .try_init();
}

#[tokio::test]
async fn test_handle_malformed_json() {
    init_test_logger();
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    handle_client_message(&state, "test_client", "{broken json").await;
    
    let result = timeout(Duration::from_millis(500), rx.recv()).await;
    assert!(result.is_err(), "Malformed JSON should not trigger a response");
}

#[tokio::test]
async fn test_handle_unknown_message_type() {
    init_test_logger();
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
async fn test_handle_missing_type_field() {
    init_test_logger();
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    handle_client_message(&state, "test_client", r#"{"data":"value"}"#).await;
    
    let result = timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "error");
                assert!(response["message"].as_str().unwrap().contains("Missing 'type'"));
            }
            _ => panic!("Expected error message"),
        }
    }
}

#[tokio::test]
async fn test_handle_ping() {
    init_test_logger();
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    handle_client_message(&state, "test_client", r#"{"type":"ping"}"#).await;
    
    let result = timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "pong");
                assert!(response.get("timestamp").is_some());
            }
            _ => panic!("Expected pong message"),
        }
    }
}

#[tokio::test]
async fn test_handle_add_strategy_missing_strategy() {
    init_test_logger();
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    handle_client_message(&state, "test_client", r#"{"type":"add_strategy"}"#).await;
    
    let result = timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "error");
                assert!(response["message"].as_str().unwrap().contains("Missing 'strategy'"));
            }
            _ => panic!("Expected error message"),
        }
    }
}

#[tokio::test]
async fn test_handle_add_strategy_invalid_json() {
    init_test_logger();
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    // Send invalid JSON strategy (malformed JSON)
    handle_client_message(&state, "test_client", r#"{"type":"add_strategy","strategy":{invalid}}"#).await;
    
    // The invalid JSON should be caught by the JSON parser and silently ignored
    // No response should be sent for malformed JSON
    let result = timeout(Duration::from_millis(500), rx.recv()).await;
    
    // The test passes if no response is received (malformed JSON is ignored)
    assert!(result.is_err(), "Malformed JSON should not trigger a response");
}

#[tokio::test]
async fn test_handle_remove_strategy_missing_name() {
    init_test_logger();
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    handle_client_message(&state, "test_client", r#"{"type":"remove_strategy"}"#).await;
    
    let result = timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "error");
                assert!(response["message"].as_str().unwrap().contains("Missing 'name'"));
            }
            _ => panic!("Expected error message"),
        }
    }
}

#[tokio::test]
async fn test_handle_list_strategies() {
    init_test_logger();
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    handle_client_message(&state, "test_client", r#"{"type":"list_strategies"}"#).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "strategy_list");
                assert!(response["strategies"].is_array());
            }
            _ => panic!("Expected strategy_list message"),
        }
    }
}

#[tokio::test]
async fn test_handle_get_strategy_missing_name() {
    init_test_logger();
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    handle_client_message(&state, "test_client", r#"{"type":"get_strategy"}"#).await;
    
    let result = timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "error");
                assert!(response["message"].as_str().unwrap().contains("Missing 'name'"));
            }
            _ => panic!("Expected error message"),
        }
    }
}

#[tokio::test]
async fn test_handle_get_nonexistent_strategy() {
    init_test_logger();
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    handle_client_message(&state, "test_client", r#"{"type":"get_strategy","name":"nonexistent"}"#).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                // Should return error or empty response
                if response["type"] == "error" {
                    assert!(response["message"].as_str().unwrap().contains("not found"));
                }
            }
            _ => panic!("Expected error message"),
        }
    }
}

#[tokio::test]
async fn test_handle_trigger_strategy_missing_name() {
    init_test_logger();
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool).await);
    let (tx, mut rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    
    handle_client_message(&state, "test_client", r#"{"type":"trigger_strategy"}"#).await;
    
    let result = timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "error");
                assert!(response["message"].as_str().unwrap().contains("Missing 'name'"));
            }
            _ => panic!("Expected error message"),
        }
    }
}