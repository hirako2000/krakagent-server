use std::sync::Arc;
use super::types::AppState;
use crate::cli::kraken::{get_ticker, get_balance, get_status};

// Make this public for testing
pub async fn handle_client_message(state: &Arc<AppState>, client_id: &str, message: &str) {
    let parsed: Result<serde_json::Value, _> = serde_json::from_str(message);
    let parsed = match parsed {
        Ok(v) => v,
        Err(e) => {
            log::error!("Failed to parse JSON from {}: {}", client_id, e);
            return;
        }
    };
    
    let msg_type = parsed.get("type").and_then(|v| v.as_str());
    
    match msg_type {
        Some("ping") => {
            handle_ping(state, client_id).await;
        }
        
        Some("get_ticker") => {
            let pair = parsed.get("pair")
                .and_then(|v| v.as_str())
                .unwrap_or("BTC/USD");
            handle_get_ticker(state, client_id, pair).await;
        }
        
        Some("get_balance") => {
            handle_get_balance(state, client_id).await;
        }
        
        Some("get_status") => {
            handle_get_status(state, client_id).await;
        }
        
        _ => {
            log::warn!("Unknown message type from {}: {:?}", client_id, msg_type);
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": format!("Unknown message type: {:?}", msg_type)
            }).to_string()).await;
        }
    }
}

async fn handle_ping(state: &Arc<AppState>, client_id: &str) {
    state.send_to_client(client_id, serde_json::json!({
        "type": "pong",
        "timestamp": chrono::Utc::now().to_rfc3339()
    }).to_string()).await;
}

async fn handle_get_ticker(state: &Arc<AppState>, client_id: &str, pair: &str) {
    match get_ticker(pair).await {
        Ok(ticker) => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "ticker",
                "pair": pair,
                "data": ticker
            }).to_string()).await;
        }
        Err(e) => {
            log::error!("Failed to get ticker for {}: {}", pair, e);
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": format!("Failed to get ticker: {}", e)
            }).to_string()).await;
        }
    }
}

async fn handle_get_balance(state: &Arc<AppState>, client_id: &str) {
    match get_balance().await {
        Ok(balance) => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "balance",
                "data": balance
            }).to_string()).await;
        }
        Err(e) => {
            log::error!("Failed to get balance: {}", e);
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": format!("Failed to get balance: {}", e)
            }).to_string()).await;
        }
    }
}

async fn handle_get_status(state: &Arc<AppState>, client_id: &str) {
    match get_status().await {
        Ok(status) => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "status",
                "data": status
            }).to_string()).await;
        }
        Err(e) => {
            log::error!("Failed to get status: {}", e);
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": format!("Failed to get status: {}", e)
            }).to_string()).await;
        }
    }
}