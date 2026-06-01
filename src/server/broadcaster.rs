use std::sync::Arc;
use super::types::AppState;
use crate::cli::kraken::get_ticker;
use crate::config::Config;

pub async fn start_ticker_broadcaster(state: Arc<AppState>, config: &Config) {
    let mut interval = tokio::time::interval(
        tokio::time::Duration::from_secs(config.ticker_update_interval_secs)
    );
    
    loop {
        interval.tick().await;
        
        // Get all subscribed pairs
        let subscribed_pairs = state.get_all_subscribed_pairs().await;
        
        // Fetch and broadcast each subscribed ticker to its subscribers
        for pair in subscribed_pairs {
            if let Ok(ticker_data) = get_ticker(&pair, None).await {
                let subscribers = state.get_ticker_subscribers(&pair).await;
                
                let message = serde_json::json!({
                    "type": "ticker",
                    "pair": pair,
                    "data": ticker_data
                }).to_string();
                
                for client_id in subscribers {
                    state.send_to_client(&client_id, message.clone()).await;
                }
            }
        }
        
        // Also keep the default broadcast for backwards compatibility (broadcasts to all clients)
        let default_pair = &config.default_ticker_pair;
        if let Ok(ticker_data) = get_ticker(default_pair, None).await {
            let message = serde_json::json!({
                "type": "ticker",
                "pair": default_pair,
                "data": ticker_data
            }).to_string();
            state.broadcast(message).await;
        }
    }
}