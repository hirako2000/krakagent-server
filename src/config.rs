use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    pub server_host: String,
    pub server_port: u16,
    pub ticker_update_interval_secs: u64,
    pub default_ticker_pair: String,
}

impl Config {
    pub fn from_env() -> Result<Self, anyhow::Error> {
        Ok(Self {
            server_host: env::var("SERVER_HOST").unwrap_or_else(|_| "127.0.0.1".to_string()),
            server_port: env::var("SERVER_PORT")
                .unwrap_or_else(|_| "8080".to_string())
                .parse()?,
            ticker_update_interval_secs: env::var("TICKER_UPDATE_INTERVAL_SECS")
                .unwrap_or_else(|_| "10".to_string())
                .parse()?,
            default_ticker_pair: env::var("DEFAULT_TICKER_PAIR")
                .unwrap_or_else(|_| "BTC/USD".to_string()),
        })
    }
    
    pub fn server_addr(&self) -> String {
        format!("{}:{}", self.server_host, self.server_port)
    }
}