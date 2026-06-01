use super::types::AppState;
use crate::llm::{LlmClient, SYSTEM_PROMPT};
use crate::cli::kraken::{
    cancel_paper_order, execute_cli_command, get_assets, get_balance, get_paper_orders, get_status,
    get_ticker, place_paper_order, reset_paper_account,
};
use crate::db::execution_log_repository::ExecutionLogRepository;
use crate::dsl::Strategy;
use std::sync::Arc;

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
            let pair = parsed
                .get("pair")
                .and_then(|v| v.as_str())
                .unwrap_or("BTC/USD");
            let format = parsed.get("format").and_then(|v| v.as_str());
            handle_get_ticker(state, client_id, pair, format).await;
        }

        Some("subscribe_ticker") => {
            let pair = parsed
                .get("pair")
                .and_then(|v| v.as_str())
                .unwrap_or("BTC/USD");
            handle_subscribe_ticker(state, client_id, pair).await;
        }

        Some("unsubscribe_ticker") => {
            let pair = parsed
                .get("pair")
                .and_then(|v| v.as_str());
            handle_unsubscribe_ticker(state, client_id, pair).await;
        }

        Some("get_balance") => {
            let format = parsed.get("format").and_then(|v| v.as_str());
            handle_get_balance(state, client_id, format).await;
        }

        Some("get_status") => {
            let format = parsed.get("format").and_then(|v| v.as_str());
            handle_get_status(state, client_id, format).await;
        }

        Some("get_assets") => {
            let format = parsed.get("format").and_then(|v| v.as_str());
            handle_get_assets(state, client_id, format).await;
        }

        Some("place_order") => {
            handle_place_order(state, client_id, &parsed).await;
        }

        Some("get_open_orders") => {
            let format = parsed.get("format").and_then(|v| v.as_str());
            handle_get_open_orders(state, client_id, format).await;
        }

        Some("cancel_order") => {
            handle_cancel_order(state, client_id, &parsed).await;
        }

        Some("reset_account") => {
            let format = parsed.get("format").and_then(|v| v.as_str());
            handle_reset_account(state, client_id, format).await;
        }

        Some("cli_command") => {
            handle_cli_command(state, client_id, &parsed).await;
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

        Some("update_strategy") => {
            handle_update_strategy(state, client_id, &parsed).await;
        }

        Some("get_execution_history") => {
            handle_get_execution_history(state, client_id, &parsed).await;
        }

        Some("generate_strategy") => {
            handle_generate_strategy(state, client_id, &parsed).await;
        }

        Some(unknown) => {
            log::warn!("Unknown message type from {}: {}", client_id, unknown);
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Unknown message type: {}", unknown)
                    })
                    .to_string(),
                )
                .await;
        }

        None => {
            log::warn!("Message without type field from {}", client_id);
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'type' field in message"
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_ping(state: &Arc<AppState>, client_id: &str) {
    state
        .send_to_client(
            client_id,
            serde_json::json!({
                "type": "pong",
                "timestamp": chrono::Utc::now().to_rfc3339()
            })
            .to_string(),
        )
        .await;
}

async fn handle_get_ticker(
    state: &Arc<AppState>,
    client_id: &str,
    pair: &str,
    format: Option<&str>,
) {
    match get_ticker(pair, format).await {
        Ok(ticker) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "ticker",
                        "pair": pair,
                        "data": ticker,
                        "format": format.unwrap_or("json")
                    })
                    .to_string(),
                )
                .await;
        }
        Err(e) => {
            log::error!("Failed to get ticker for {}: {}", pair, e);
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Failed to get ticker: {}", e)
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_subscribe_ticker(state: &Arc<AppState>, client_id: &str, pair: &str) {
    log::info!("Client {} subscribing to ticker {}", client_id, pair);
    
    // Add client to subscribers
    state.subscribe_to_ticker(client_id, pair).await;
    
    // Send initial ticker immediately
    match get_ticker(pair, None).await {
        Ok(ticker_data) => {
            state.send_to_client(
                client_id,
                serde_json::json!({
                    "type": "ticker",
                    "pair": pair,
                    "data": ticker_data
                }).to_string(),
            ).await;
            log::info!("Sent initial ticker for {} to client {}", pair, client_id);
        }
        Err(e) => {
            log::error!("Failed to get initial ticker for {}: {}", pair, e);
            state.send_to_client(
                client_id,
                serde_json::json!({
                    "type": "error",
                    "message": format!("Failed to get ticker for {}: {}", pair, e)
                }).to_string(),
            ).await;
        }
    }
}

async fn handle_unsubscribe_ticker(state: &Arc<AppState>, client_id: &str, pair: Option<&str>) {
    match pair {
        Some(p) => {
            log::info!("Client {} unsubscribing from ticker {}", client_id, p);
            state.unsubscribe_from_ticker(client_id, p).await;
        }
        None => {
            log::info!("Client {} unsubscribing from all tickers", client_id);
            state.unsubscribe_client_from_all(client_id).await;
        }
    }
}

async fn handle_get_balance(state: &Arc<AppState>, client_id: &str, format: Option<&str>) {
    match get_balance(format).await {
        Ok(balance) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "balance",
                        "data": balance,
                        "format": format.unwrap_or("json")
                    })
                    .to_string(),
                )
                .await;
        }
        Err(e) => {
            log::error!("Failed to get balance: {}", e);
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Failed to get balance: {}", e)
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_get_status(state: &Arc<AppState>, client_id: &str, format: Option<&str>) {
    match get_status(format).await {
        Ok(status) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "status",
                        "data": status,
                        "format": format.unwrap_or("json")
                    })
                    .to_string(),
                )
                .await;
        }
        Err(e) => {
            log::error!("Failed to get status: {}", e);
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Failed to get status: {}", e)
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_get_assets(state: &Arc<AppState>, client_id: &str, format: Option<&str>) {
    match get_assets(format).await {
        Ok(assets) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "assets",
                        "data": assets,
                        "format": format.unwrap_or("json")
                    })
                    .to_string(),
                )
                .await;
        }
        Err(e) => {
            log::error!("Failed to get assets: {}", e);
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Failed to get assets: {}", e)
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_place_order(state: &Arc<AppState>, client_id: &str, parsed: &serde_json::Value) {
    let side = match parsed.get("side").and_then(|v| v.as_str()) {
        Some(s) => s.to_string(),
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'side' field (buy/sell)"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    let pair = match parsed.get("pair").and_then(|v| v.as_str()) {
        Some(p) => p.to_string(),
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'pair' field"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    let volume = match parsed.get("volume").and_then(|v| v.as_f64()) {
        Some(v) => v,
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'volume' field"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    let order_type = parsed
        .get("order_type")
        .and_then(|v| v.as_str())
        .unwrap_or("market")
        .to_string();

    let price = parsed.get("price").and_then(|v| v.as_f64());

    let format = parsed
        .get("format")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string()); // Convert to Option<String>

    log::info!(
        "Placing order for {}: {} {} {} (type: {}, price: {:?})",
        client_id,
        side,
        pair,
        volume,
        order_type,
        price
    );

    let state_clone = state.clone();
    let client_id_clone = client_id.to_string();

    tokio::spawn(async move {
        match place_paper_order(
            &side,
            &pair,
            volume,
            &order_type,
            price,
            format.as_deref(), // Convert Option<String> to Option<&str>
        )
        .await
        {
            Ok(output) => {
                state_clone
                    .send_to_client(
                        &client_id_clone,
                        serde_json::json!({
                            "type": "order_placed",
                            "output": output,
                            "side": side,
                            "pair": pair,
                            "volume": volume,
                            "order_type": order_type,
                            "price": price,
                            "format": format.unwrap_or_else(|| "json".to_string())
                        })
                        .to_string(),
                    )
                    .await;
            }
            Err(e) => {
                log::error!("Order failed: {}", e);
                state_clone
                    .send_to_client(
                        &client_id_clone,
                        serde_json::json!({
                            "type": "error",
                            "message": format!("Order failed: {}", e)
                        })
                        .to_string(),
                    )
                    .await;
            }
        }
    });
}

async fn handle_get_open_orders(state: &Arc<AppState>, client_id: &str, format: Option<&str>) {
    match get_paper_orders(format).await {
        Ok(orders) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "open_orders",
                        "data": orders,
                        "format": format.unwrap_or("json")
                    })
                    .to_string(),
                )
                .await;
        }
        Err(e) => {
            log::error!("Failed to get open orders: {}", e);
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Failed to get open orders: {}", e)
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_cancel_order(state: &Arc<AppState>, client_id: &str, parsed: &serde_json::Value) {
    let order_id = match parsed.get("orderId").and_then(|v| v.as_str()) {
        Some(id) => id.to_string(),
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'orderId' field"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    let format = parsed.get("format").and_then(|v| v.as_str());

    log::info!("Cancelling order for {}: {}", client_id, order_id);

    let state_clone = state.clone();
    let client_id_clone = client_id.to_string();
    let order_id_clone = order_id.clone();
    let format_clone = format.map(|s| s.to_string());

    tokio::spawn(async move {
        match cancel_paper_order(&order_id_clone, format_clone.as_deref()).await {
            Ok(result) => {
                state_clone
                    .send_to_client(
                        &client_id_clone,
                        serde_json::json!({
                            "type": "order_cancelled",
                            "orderId": order_id_clone,
                            "data": result,
                            "format": format_clone.unwrap_or_else(|| "json".to_string())
                        })
                        .to_string(),
                    )
                    .await;
            }
            Err(e) => {
                log::error!("Failed to cancel order: {}", e);
                state_clone
                    .send_to_client(
                        &client_id_clone,
                        serde_json::json!({
                            "type": "error",
                            "message": format!("Failed to cancel order: {}", e)
                        })
                        .to_string(),
                    )
                    .await;
            }
        }
    });
}

async fn handle_reset_account(state: &Arc<AppState>, client_id: &str, format: Option<&str>) {
    match reset_paper_account(format).await {
        Ok(result) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "account_reset",
                        "data": result,
                        "format": format.unwrap_or("json")
                    })
                    .to_string(),
                )
                .await;
        }
        Err(e) => {
            log::error!("Failed to reset account: {}", e);
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Failed to reset account: {}", e)
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_cli_command(state: &Arc<AppState>, client_id: &str, parsed: &serde_json::Value) {
    let command_id = match parsed.get("commandId").and_then(|v| v.as_str()) {
        Some(id) => id.to_string(),
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'commandId' field for cli_command"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    let command = match parsed.get("command").and_then(|v| v.as_str()) {
        Some(cmd) => cmd,
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "cli_response",
                        "commandId": command_id,
                        "error": "Missing 'command' field"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    let format = parsed.get("format").and_then(|v| v.as_str());

    log::info!(
        "Executing CLI command for {}: {} (format: {:?})",
        client_id,
        command,
        format
    );

    // Execute the command in a separate task to avoid blocking
    let state_clone = state.clone();
    let client_id_clone = client_id.to_string();
    let command_owned = command.to_string();
    let command_id_clone = command_id.clone();
    let format_clone = format.map(|s| s.to_string());

    tokio::spawn(async move {
        match execute_cli_command(&command_owned, format_clone.as_deref()).await {
            Ok(output) => {
                state_clone
                    .send_to_client(
                        &client_id_clone,
                        serde_json::json!({
                            "type": "cli_response",
                            "commandId": command_id_clone,
                            "output": output,
                            "format": format_clone.unwrap_or_else(|| "json".to_string())
                        })
                        .to_string(),
                    )
                    .await;
            }
            Err(e) => {
                log::error!("CLI command failed: {}", e);
                state_clone
                    .send_to_client(
                        &client_id_clone,
                        serde_json::json!({
                            "type": "cli_response",
                            "commandId": command_id_clone,
                            "error": e.to_string()
                        })
                        .to_string(),
                    )
                    .await;
            }
        }
    });
}

// DSL Handlers
async fn handle_add_strategy(state: &Arc<AppState>, client_id: &str, parsed: &serde_json::Value) {
    let strategy_json = match parsed.get("strategy") {
        Some(s) => s,
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'strategy' field"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    let strategy: Result<Strategy, _> = serde_json::from_value(strategy_json.clone());
    let strategy = match strategy {
        Ok(s) => s,
        Err(e) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Invalid strategy JSON: {}", e)
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    match state.scheduler.add_strategy(strategy.clone()).await {
        Ok(_) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "strategy_added",
                        "name": strategy.name
                    })
                    .to_string(),
                )
                .await;
        }
        Err(e) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Failed to add strategy: {}", e)
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_remove_strategy(
    state: &Arc<AppState>,
    client_id: &str,
    parsed: &serde_json::Value,
) {
    let name = match parsed.get("name").and_then(|n| n.as_str()) {
        Some(n) => n,
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'name' field"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    match state.scheduler.remove_strategy(name).await {
        Ok(_) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "strategy_removed",
                        "name": name
                    })
                    .to_string(),
                )
                .await;
        }
        Err(e) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Failed to remove strategy: {}", e)
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_list_strategies(state: &Arc<AppState>, client_id: &str) {
    let strategies = state.scheduler.list_strategies().await;
    
    // Get full strategy objects for each
    let mut full_strategies = Vec::new();
    for name in strategies {
        if let Some(strategy) = state.scheduler.get_strategy(&name).await {
            full_strategies.push(strategy);
        }
    }
    
    state
        .send_to_client(
            client_id,
            serde_json::json!({
                "type": "strategy_list",
                "strategies": full_strategies
            })
            .to_string(),
        )
        .await;
}

async fn handle_trigger_strategy(
    state: &Arc<AppState>,
    client_id: &str,
    parsed: &serde_json::Value,
) {
    let name = match parsed.get("name").and_then(|n| n.as_str()) {
        Some(n) => n,
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'name' field"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    match state.scheduler.trigger_strategy_now(name).await {
        Ok(_) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "strategy_triggered",
                        "name": name
                    })
                    .to_string(),
                )
                .await;
        }
        Err(e) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Failed to trigger strategy: {}", e)
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_get_strategy(state: &Arc<AppState>, client_id: &str, parsed: &serde_json::Value) {
    let name = match parsed.get("name").and_then(|n| n.as_str()) {
        Some(n) => n,
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'name' field"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    match state.scheduler.get_strategy(name).await {
        Some(strategy) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "strategy_details",
                        "strategy": strategy
                    })
                    .to_string(),
                )
                .await;
        }
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Strategy '{}' not found", name)
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_update_strategy(
    state: &Arc<AppState>,
    client_id: &str,
    parsed: &serde_json::Value,
) {
    let name = match parsed.get("name").and_then(|v| v.as_str()) {
        Some(n) => n,
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'name' field"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    let strategy_json = match parsed.get("strategy") {
        Some(s) => s,
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'strategy' field"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    let strategy: Result<Strategy, _> = serde_json::from_value(strategy_json.clone());
    let strategy = match strategy {
        Ok(s) => s,
        Err(e) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Invalid strategy JSON: {}", e)
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    // If name changed, first verify new name doesn't already exist
    if name != strategy.name {
        if let Some(_existing) = state.scheduler.get_strategy(&strategy.name).await {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Strategy with name '{}' already exists", strategy.name)
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    }

    // Remove old strategy from scheduler (doesn't delete from DB)
    if let Err(e) = state.scheduler.remove_strategy(name).await {
        // If strategy doesn't exist, that's fine - continue
        log::warn!("Failed to remove old strategy '{}': {}", name, e);
    }

    // Add updated strategy (this saves to DB and starts scheduler)
    match state.scheduler.add_strategy(strategy.clone()).await {
        Ok(_) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "strategy_updated",
                        "old_name": name,
                        "strategy": strategy
                    })
                    .to_string(),
                )
                .await;
        }
        Err(e) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("Failed to add updated strategy: {}", e)
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_get_execution_history(
    state: &Arc<AppState>,
    client_id: &str,
    parsed: &serde_json::Value,
) {
    let strategy_name = match parsed.get("strategy_name").and_then(|v| v.as_str()) {
        Some(name) => name,
        None => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "error",
                        "message": "Missing 'strategy_name' field"
                    })
                    .to_string(),
                )
                .await;
            return;
        }
    };

    let limit = parsed.get("limit").and_then(|v| v.as_i64()).unwrap_or(100) as i32;

    let log_repo = ExecutionLogRepository::new(state.pool.clone());
    match log_repo
        .get_grouped_executions(strategy_name, Some(limit))
        .await
    {
        Ok(executions) => {
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "execution_history",
                        "strategy_name": strategy_name,
                        "executions": executions
                    })
                    .to_string(),
                )
                .await;
        }
        Err(e) => {
            log::error!(
                "Failed to get execution history for {}: {}",
                strategy_name,
                e
            );
            // Return empty history instead of error
            state
                .send_to_client(
                    client_id,
                    serde_json::json!({
                        "type": "execution_history",
                        "strategy_name": strategy_name,
                        "executions": []
                    })
                    .to_string(),
                )
                .await;
        }
    }
}

async fn handle_generate_strategy(
    state: &Arc<AppState>,
    client_id: &str,
    parsed: &serde_json::Value,
) {
    let description = match parsed.get("description").and_then(|v| v.as_str()) {
        Some(desc) => desc,
        None => {
            state.send_to_client(
                client_id,
                serde_json::json!({
                    "type": "error",
                    "message": "Missing 'description' field"
                }).to_string(),
            ).await;
            return;
        }
    };

    let llm_config = match state.llm_config.as_ref() {
        Some(cfg) => cfg,
        None => {
            state.send_to_client(
                client_id,
                serde_json::json!({
                    "type": "error",
                    "message": "LLM not configured. Set LLM_PROVIDER, LLM_API_KEY environment variables."
                }).to_string(),
            ).await;
            return;
        }
    };

    let llm_client = LlmClient::new(llm_config.clone(), SYSTEM_PROMPT.to_string());

    state.send_to_client(
        client_id,
        serde_json::json!({
            "type": "strategy_generating",
            "description": description
        }).to_string(),
    ).await;

    let state_clone = state.clone();
    let client_id_clone = client_id.to_string();
    let description_owned = description.to_string();

    tokio::spawn(async move {
        match llm_client.generate_strategy(&description_owned).await {
            Ok(strategy_json) => {
                match serde_json::from_str::<crate::dsl::Strategy>(&strategy_json) {
                    Ok(strategy) => {
                        // Save to database and scheduler
                        match state_clone.scheduler.add_strategy(strategy.clone()).await {
                            Ok(_) => {
                                let _ = state_clone.send_to_client(
                                    &client_id_clone,
                                    serde_json::json!({
                                        "type": "strategy_generated_and_added",
                                        "strategy": strategy,
                                        "raw_json": strategy_json,
                                        "message": format!("Strategy '{}' has been created and activated", strategy.name)
                                    }).to_string(),
                                ).await;
                            }
                            Err(e) => {
                                let _ = state_clone.send_to_client(
                                    &client_id_clone,
                                    serde_json::json!({
                                        "type": "error",
                                        "message": format!("Strategy generated but failed to save: {}", e),
                                        "strategy": strategy,
                                        "raw_json": strategy_json
                                    }).to_string(),
                                ).await;
                            }
                        }
                    }
                    Err(e) => {
                        let _ = state_clone.send_to_client(
                            &client_id_clone,
                            serde_json::json!({
                                "type": "error",
                                "message": format!("Generated invalid strategy JSON: {}\n\nRaw output:\n{}", e, strategy_json)
                            }).to_string(),
                        ).await;
                    }
                }
            }
            Err(e) => {
                let _ = state_clone.send_to_client(
                    &client_id_clone,
                    serde_json::json!({
                        "type": "error",
                        "message": format!("LLM generation failed: {}", e)
                    }).to_string(),
                ).await;
            }
        }
    });
}