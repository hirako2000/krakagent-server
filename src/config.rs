use std::env;
use dotenv::dotenv;
use crate::llm::{LlmConfig, LlmProvider};

#[derive(Debug, Clone)]
pub struct Config {
    pub server_host: String,
    pub server_port: u16,
    pub ticker_update_interval_secs: u64,
    pub default_ticker_pair: String,
}

impl Config {
    pub fn from_env() -> Result<Self, anyhow::Error> {
        // Load .env file if it exists
        dotenv().ok();
        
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

    pub fn llm_config(&self) -> Option<LlmConfig> {
        let provider = env::var("LLM_PROVIDER").ok()?;
        let api_key = env::var("LLM_API_KEY").ok()?;
        let model = env::var("LLM_MODEL").unwrap_or_else(|_| match provider.as_str() {
            "deepseek" => "deepseek-chat".to_string(),
            "openai" => "gpt-4o-mini".to_string(),
            "anthropic" => "claude-3-5-haiku-latest".to_string(),
            _ => "".to_string(),
        });
        
        if model.is_empty() {
            return None;
        }
        
        let provider_enum = match provider.as_str() {
            "deepseek" => LlmProvider::DeepSeek,
            "openai" => LlmProvider::OpenAI,
            "anthropic" => LlmProvider::Anthropic,
            _ => return None,
        };
        
        Some(LlmConfig {
            provider: provider_enum,
            api_key,
            model,
        })
    }
}