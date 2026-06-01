use kraken_agent_server::server::AppState;
use kraken_agent_server::server::handlers::handle_client_message;
use kraken_agent_server::db;
use kraken_agent_server::dsl::{Strategy, Step, ComputeOp, Modifier, ModifierValue, CommandStep};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use serde_json::json;

fn init_test_logger() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Error)
        .is_test(true)
        .try_init();
}

async fn setup_test_state() -> (Arc<AppState>, mpsc::UnboundedReceiver<Message>) {
    let pool = db::create_pool(":memory:").await.unwrap();
    let state = Arc::new(AppState::new(pool, None).await);
    let (tx, rx) = mpsc::unbounded_channel();
    state.add_client("test_client".to_string(), tx).await;
    (state, rx)
}

#[tokio::test]
async fn test_handle_malformed_json() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    handle_client_message(&state, "test_client", "{broken json").await;
    
    let result = timeout(Duration::from_millis(500), rx.recv()).await;
    assert!(result.is_err(), "Malformed JSON should not trigger a response");
}

#[tokio::test]
async fn test_handle_unknown_message_type() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    handle_client_message(&state, "test_client", r#"{"type":"unknown"}"#).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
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
    let (state, mut rx) = setup_test_state().await;
    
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
    let (state, mut rx) = setup_test_state().await;
    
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
async fn test_handle_subscribe_ticker() {
    init_test_logger();
    let (state, _) = setup_test_state().await;
    
    handle_client_message(&state, "test_client", r#"{"type":"subscribe_ticker","pair":"BTC/USD"}"#).await;
    
    let subscribers = state.get_ticker_subscribers("BTC/USD").await;
    assert_eq!(subscribers.len(), 1);
    assert_eq!(subscribers[0], "test_client");
}

#[tokio::test]
async fn test_handle_unsubscribe_ticker() {
    init_test_logger();
    let (state, _) = setup_test_state().await;
    
    state.subscribe_to_ticker("test_client", "BTC/USD").await;
    
    handle_client_message(&state, "test_client", r#"{"type":"unsubscribe_ticker","pair":"BTC/USD"}"#).await;
    
    let subscribers = state.get_ticker_subscribers("BTC/USD").await;
    assert_eq!(subscribers.len(), 0);
}

#[tokio::test]
async fn test_handle_unsubscribe_all_tickers() {
    init_test_logger();
    let (state, _) = setup_test_state().await;
    
    state.subscribe_to_ticker("test_client", "BTC/USD").await;
    state.subscribe_to_ticker("test_client", "ETH/USD").await;
    
    handle_client_message(&state, "test_client", r#"{"type":"unsubscribe_ticker"}"#).await;
    
    let btc_subscribers = state.get_ticker_subscribers("BTC/USD").await;
    let eth_subscribers = state.get_ticker_subscribers("ETH/USD").await;
    assert_eq!(btc_subscribers.len(), 0);
    assert_eq!(eth_subscribers.len(), 0);
}

#[tokio::test]
async fn test_handle_add_strategy_missing_strategy() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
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
    let (state, mut rx) = setup_test_state().await;
    
    handle_client_message(&state, "test_client", r#"{"type":"add_strategy","strategy":{invalid}}"#).await;
    
    let result = timeout(Duration::from_millis(500), rx.recv()).await;
    assert!(result.is_err(), "Malformed JSON should not trigger a response");
}

#[tokio::test]
async fn test_handle_add_strategy_valid() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    let strategy = Strategy {
        id: None,
        name: "test_strategy".to_string(),
        description: "Test strategy".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "price".to_string(),
                modifier: Modifier { 
                    op: "*".to_string(), 
                    value: ModifierValue::Number(2.0) 
                },
                save_as: "result".to_string(),
            }),
        ],
    };
    
    let msg = json!({
        "type": "add_strategy",
        "strategy": strategy
    }).to_string();
    
    handle_client_message(&state, "test_client", &msg).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "strategy_added");
                assert_eq!(response["name"], "test_strategy");
            }
            _ => panic!("Expected strategy_added message"),
        }
    }
}

#[tokio::test]
async fn test_handle_remove_strategy_missing_name() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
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
async fn test_handle_remove_strategy_valid() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    let strategy = Strategy {
        id: None,
        name: "remove_test".to_string(),
        description: "Test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![],
    };
    
    state.scheduler.add_strategy(strategy).await.unwrap();
    
    handle_client_message(&state, "test_client", r#"{"type":"remove_strategy","name":"remove_test"}"#).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "strategy_removed");
                assert_eq!(response["name"], "remove_test");
            }
            _ => panic!("Expected strategy_removed message"),
        }
    }
}

#[tokio::test]
async fn test_handle_list_strategies() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    let strategy = Strategy {
        id: None,
        name: "list_test".to_string(),
        description: "Test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![],
    };
    
    state.scheduler.add_strategy(strategy).await.unwrap();
    
    handle_client_message(&state, "test_client", r#"{"type":"list_strategies"}"#).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "strategy_list");
                assert!(response["strategies"].is_array());
                assert_eq!(response["strategies"].as_array().unwrap().len(), 1);
            }
            _ => panic!("Expected strategy_list message"),
        }
    }
}

#[tokio::test]
async fn test_handle_get_strategy_missing_name() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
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
async fn test_handle_get_strategy_not_found() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    handle_client_message(&state, "test_client", r#"{"type":"get_strategy","name":"nonexistent"}"#).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "error");
                assert!(response["message"].as_str().unwrap().contains("not found"));
            }
            _ => panic!("Expected error message"),
        }
    }
}

#[tokio::test]
async fn test_handle_get_strategy_found() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    let strategy = Strategy {
        id: None,
        name: "get_test".to_string(),
        description: "Test get".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![],
    };
    
    state.scheduler.add_strategy(strategy).await.unwrap();
    
    handle_client_message(&state, "test_client", r#"{"type":"get_strategy","name":"get_test"}"#).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "strategy_details");
                assert_eq!(response["strategy"]["name"], "get_test");
                assert_eq!(response["strategy"]["description"], "Test get");
            }
            _ => panic!("Expected strategy_details message"),
        }
    }
}

#[tokio::test]
async fn test_handle_trigger_strategy_missing_name() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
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

#[tokio::test]
async fn test_handle_trigger_strategy_not_found() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    handle_client_message(&state, "test_client", r#"{"type":"trigger_strategy","name":"nonexistent"}"#).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "error");
                assert!(response["message"].as_str().unwrap().contains("not found"));
            }
            _ => panic!("Expected error message"),
        }
    }
}

#[tokio::test]
async fn test_handle_trigger_strategy_found() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    let strategy = Strategy {
        id: None,
        name: "trigger_test".to_string(),
        description: "Test trigger".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Command(CommandStep {
                id: None,
                description: Some("Set price".to_string()),
                condition: None,
                command: vec!["echo".to_string(), "100".to_string()],
                save_output_as: "price".to_string(),
            }),
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "price".to_string(),
                modifier: Modifier { 
                    op: "*".to_string(), 
                    value: ModifierValue::Number(2.0) 
                },
                save_as: "result".to_string(),
            }),
        ],
    };
    
    state.scheduler.add_strategy(strategy).await.unwrap();
    
    handle_client_message(&state, "test_client", r#"{"type":"trigger_strategy","name":"trigger_test"}"#).await;
    
    let result = timeout(Duration::from_secs(3), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "strategy_triggered");
                assert_eq!(response["name"], "trigger_test");
            }
            _ => panic!("Expected strategy_triggered message"),
        }
    }
}

#[tokio::test]
async fn test_handle_update_strategy_missing_name() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    let strategy = Strategy {
        id: None,
        name: "update_test".to_string(),
        description: "Original".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![],
    };
    
    let msg = json!({
        "type": "update_strategy",
        "strategy": strategy
    }).to_string();
    
    handle_client_message(&state, "test_client", &msg).await;
    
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
async fn test_handle_update_strategy_missing_strategy() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    handle_client_message(&state, "test_client", r#"{"type":"update_strategy","name":"test"}"#).await;
    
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
async fn test_handle_update_strategy_valid() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    let original_strategy = Strategy {
        id: None,
        name: "update_me".to_string(),
        description: "Original description".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![],
    };
    
    state.scheduler.add_strategy(original_strategy).await.unwrap();
    
    let updated_strategy = Strategy {
        id: None,
        name: "update_me".to_string(),
        description: "Updated description".to_string(),
        schedule: "every_5_minutes".to_string(),
        steps: vec![],
    };
    
    let msg = json!({
        "type": "update_strategy",
        "name": "update_me",
        "strategy": updated_strategy
    }).to_string();
    
    handle_client_message(&state, "test_client", &msg).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "strategy_updated");
                assert_eq!(response["old_name"], "update_me");
                assert_eq!(response["strategy"]["description"], "Updated description");
            }
            _ => panic!("Expected strategy_updated message"),
        }
    }
}

#[tokio::test]
async fn test_handle_get_execution_history_missing_name() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    handle_client_message(&state, "test_client", r#"{"type":"get_execution_history"}"#).await;
    
    let result = timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "error");
                assert!(response["message"].as_str().unwrap().contains("Missing 'strategy_name'"));
            }
            _ => panic!("Expected error message"),
        }
    }
}

#[tokio::test]
async fn test_handle_get_execution_history_empty() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    handle_client_message(&state, "test_client", r#"{"type":"get_execution_history","strategy_name":"nonexistent"}"#).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "execution_history");
                assert_eq!(response["strategy_name"], "nonexistent");
                assert_eq!(response["executions"].as_array().unwrap().len(), 0);
            }
            _ => panic!("Expected execution_history message"),
        }
    }
}

#[tokio::test]
async fn test_handle_generate_strategy_missing_description() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    handle_client_message(&state, "test_client", r#"{"type":"generate_strategy"}"#).await;
    
    let result = timeout(Duration::from_secs(1), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "error");
                assert!(response["message"].as_str().unwrap().contains("Missing 'description'"));
            }
            _ => panic!("Expected error message"),
        }
    }
}

#[tokio::test]
async fn test_handle_generate_strategy_no_llm_config() {
    init_test_logger();
    let (state, mut rx) = setup_test_state().await;
    
    handle_client_message(&state, "test_client", r#"{"type":"generate_strategy","description":"Buy when price is low"}"#).await;
    
    let result = timeout(Duration::from_secs(2), rx.recv()).await;
    assert!(result.is_ok());
    
    if let Some(msg) = result.unwrap() {
        match msg {
            Message::Text(text) => {
                let response: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(response["type"], "error");
                assert!(response["message"].as_str().unwrap().contains("LLM not configured"));
            }
            _ => panic!("Expected error message"),
        }
    }
}