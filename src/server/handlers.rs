use std::sync::Arc;
use super::types::AppState;
use crate::cli::kraken::{get_ticker, get_balance, get_status};
use crate::dsl::Strategy;
use crate::db::execution_log_repository::ExecutionLogRepository;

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
        
        Some("add_strategy") => {
            handle_add_strategy(state, client_id, &parsed).await;
        }
        
        Some("remove_strategy") => {
            handle_remove_strategy(state, client_id, &parsed).await;
        }
        
        Some("list_strategies") => {
            handle_list_strategies(state, client_id).await;
        }
        
        Some("trigger_strategy") => {
            handle_trigger_strategy(state, client_id, &parsed).await;
        }
        
        Some("get_strategy") => {
            handle_get_strategy(state, client_id, &parsed).await;
        }
        
        Some("get_execution_history") => {
            handle_get_execution_history(state, client_id, &parsed).await;
        }
        
        Some(unknown) => {
            log::warn!("Unknown message type from {}: {}", client_id, unknown);
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": format!("Unknown message type: {}", unknown)
            }).to_string()).await;
        }
        
        None => {
            log::warn!("Message without type field from {}", client_id);
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": "Missing 'type' field in message"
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

// DSL Handlers
async fn handle_add_strategy(state: &Arc<AppState>, client_id: &str, parsed: &serde_json::Value) {
    let strategy_json = match parsed.get("strategy") {
        Some(s) => s,
        None => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": "Missing 'strategy' field"
            }).to_string()).await;
            return;
        }
    };
    
    let strategy: Result<Strategy, _> = serde_json::from_value(strategy_json.clone());
    let strategy = match strategy {
        Ok(s) => s,
        Err(e) => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": format!("Invalid strategy JSON: {}", e)
            }).to_string()).await;
            return;
        }
    };
    
    match state.scheduler.add_strategy(strategy.clone()).await {
        Ok(_) => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "strategy_added",
                "name": strategy.name
            }).to_string()).await;
        }
        Err(e) => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": format!("Failed to add strategy: {}", e)
            }).to_string()).await;
        }
    }
}

async fn handle_remove_strategy(state: &Arc<AppState>, client_id: &str, parsed: &serde_json::Value) {
    let name = match parsed.get("name").and_then(|n| n.as_str()) {
        Some(n) => n,
        None => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": "Missing 'name' field"
            }).to_string()).await;
            return;
        }
    };
    
    match state.scheduler.remove_strategy(name).await {
        Ok(_) => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "strategy_removed",
                "name": name
            }).to_string()).await;
        }
        Err(e) => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": format!("Failed to remove strategy: {}", e)
            }).to_string()).await;
        }
    }
}

async fn handle_list_strategies(state: &Arc<AppState>, client_id: &str) {
    let strategies = state.scheduler.list_strategies().await;
    state.send_to_client(client_id, serde_json::json!({
        "type": "strategy_list",
        "strategies": strategies
    }).to_string()).await;
}

async fn handle_trigger_strategy(state: &Arc<AppState>, client_id: &str, parsed: &serde_json::Value) {
    let name = match parsed.get("name").and_then(|n| n.as_str()) {
        Some(n) => n,
        None => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": "Missing 'name' field"
            }).to_string()).await;
            return;
        }
    };
    
    match state.scheduler.trigger_strategy_now(name).await {
        Ok(_) => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "strategy_triggered",
                "name": name
            }).to_string()).await;
        }
        Err(e) => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": format!("Failed to trigger strategy: {}", e)
            }).to_string()).await;
        }
    }
}

async fn handle_get_strategy(state: &Arc<AppState>, client_id: &str, parsed: &serde_json::Value) {
    let name = match parsed.get("name").and_then(|n| n.as_str()) {
        Some(n) => n,
        None => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": "Missing 'name' field"
            }).to_string()).await;
            return;
        }
    };
    
    match state.scheduler.get_strategy(name).await {
        Some(strategy) => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "strategy_details",
                "strategy": strategy
            }).to_string()).await;
        }
        None => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": format!("Strategy '{}' not found", name)
            }).to_string()).await;
        }
    }
}

async fn handle_get_execution_history(state: &Arc<AppState>, client_id: &str, parsed: &serde_json::Value) {
    let strategy_name = match parsed.get("strategy_name").and_then(|v| v.as_str()) {
        Some(name) => name,
        None => {
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": "Missing 'strategy_name' field"
            }).to_string()).await;
            return;
        }
    };
    
    let limit = parsed.get("limit").and_then(|v| v.as_i64()).unwrap_or(100) as i32;
    
    println!("\n========== EXECUTION HISTORY REQUEST ==========");
    println!("Strategy name: '{}'", strategy_name);
    println!("Limit: {}", limit);
    println!("============================================\n");
    
    let log_repo = ExecutionLogRepository::new(state.pool.clone());
    match log_repo.get_grouped_executions(strategy_name, Some(limit)).await {
        Ok(executions) => {
            println!("✅ Found {} grouped executions for '{}'", executions.len(), strategy_name);
            state.send_to_client(client_id, serde_json::json!({
                "type": "execution_history",
                "strategy_name": strategy_name,
                "executions": executions
            }).to_string()).await;
        }
        Err(e) => {
            println!("❌ Error: {}", e);
            log::error!("Failed to get execution history for {}: {}", strategy_name, e);
            state.send_to_client(client_id, serde_json::json!({
                "type": "error",
                "message": format!("Failed to get execution history: {}", e)
            }).to_string()).await;
        }
    }
}