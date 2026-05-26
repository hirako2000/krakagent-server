use serde_json::{Value, json};
use anyhow::Result;

pub fn normalize_ticker_response(raw: Value, requested_pair: &str) -> Value {
    let pair_key = match raw.as_object().and_then(|obj| obj.keys().next()) {
        Some(key) => key,
        None => return raw,
    };
    
    let ticker_data = match raw.get(pair_key) {
        Some(data) => data,
        None => return raw,
    };
    
    let price = ticker_data
        .get("c")
        .and_then(|c| c.as_array())
        .and_then(|arr| arr.first())
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse::<f64>().ok());
    
    let volume = ticker_data
        .get("c")
        .and_then(|c| c.as_array())
        .and_then(|arr| arr.get(1))
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse::<f64>().ok());
    
    json!({
        "pair": requested_pair,
        "price": price,
        "volume": volume,
    })
}

pub fn normalize_ohlc_response(raw: Value, requested_pair: &str, interval_minutes: u64) -> Result<Value> {
    let pair_key = match raw.as_object().and_then(|obj| obj.keys().next()) {
        Some(key) => key,
        None => return Ok(raw),
    };
    
    let candles_array = match raw.get(pair_key).and_then(|v| v.as_array()) {
        Some(arr) => arr,
        None => return Ok(raw),
    };
    
    if candles_array.is_empty() {
        return Ok(json!({
            "pair": requested_pair,
            "interval": interval_minutes,
            "candles": {
                "current": null,
                "previous": null,
                "all": []
            }
        }));
    }
    
    let mut normalized_candles = Vec::new();
    
    for candle in candles_array {
        if let Value::Array(values) = candle {
            if values.len() >= 8 {
                let candle_obj = json!({
                    "timestamp": values[0].as_i64().or_else(|| values[0].as_str().and_then(|s| s.parse().ok())),
                    "open": values[1].as_str().and_then(|s| s.parse::<f64>().ok()),
                    "high": values[2].as_str().and_then(|s| s.parse::<f64>().ok()),
                    "low": values[3].as_str().and_then(|s| s.parse::<f64>().ok()),
                    "close": values[4].as_str().and_then(|s| s.parse::<f64>().ok()),
                    "vwap": values[5].as_str().and_then(|s| s.parse::<f64>().ok()),
                    "volume": values[6].as_str().and_then(|s| s.parse::<f64>().ok()),
                    "trades": values[7].as_i64().or_else(|| values[7].as_str().and_then(|s| s.parse().ok())),
                });
                normalized_candles.push(candle_obj);
            }
        }
    }
    
    normalized_candles.reverse();
    
    let current = normalized_candles.first().cloned();
    let previous = normalized_candles.get(1).cloned();
    
    Ok(json!({
        "pair": requested_pair,
        "interval": interval_minutes,
        "candles": {
            "current": current,
            "previous": previous,
            "all": normalized_candles
        }
    }))
}

pub fn should_normalize_command(command: &[String]) -> Option<NormalizationType> {
    if command.len() < 2 {
        return None;
    }
    
    match command[1].as_str() {
        "ticker" => Some(NormalizationType::Ticker),
        "ohlc" => Some(NormalizationType::Ohlc),
        _ => None,
    }
}

pub enum NormalizationType {
    Ticker,
    Ohlc,
}