use std::sync::Arc;
use super::types::AppState;
use crate::cli::kraken::get_ticker;
use crate::config::Config;

pub async fn start_ticker_broadcaster(state: Arc<AppState>, config: &Config) {
    let mut interval = tokio::time::interval(
        tokio::time::Duration::from_secs(config.ticker_update_interval_secs)
    );
    let pair = config.default_ticker_pair.clone();
    
    loop {
        interval.tick().await;
        
        if let Ok(ticker_data) = get_ticker(&pair, None).await {
            let message = serde_json::json!({
                "type": "ticker",
                "pair": pair,
                "data": ticker_data
            }).to_string();
            
            state.broadcast(message).await;
        }
    }
}