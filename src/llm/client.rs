use anyhow::Result;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LlmConfig {
    pub provider: LlmProvider,
    pub api_key: String,
    pub model: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LlmProvider {
    DeepSeek,
    OpenAI,
    Anthropic,
}

pub struct LlmClient {
    client: Client,
    config: LlmConfig,
    system_prompt: String,
}

impl LlmClient {
    pub fn new(config: LlmConfig, system_prompt: String) -> Self {
        Self {
            client: Client::new(),
            config,
            system_prompt,
        }
    }

    fn get_api_url(&self) -> &str {
        match self.config.provider {
            LlmProvider::DeepSeek => "https://api.deepseek.com/v1/chat/completions",
            LlmProvider::OpenAI => "https://api.openai.com/v1/chat/completions",
            LlmProvider::Anthropic => "https://api.anthropic.com/v1/messages",
        }
    }

    pub async fn generate_strategy(&self, user_description: &str) -> Result<String> {
        let full_prompt = format!(
            "{}\n\nGenerate a valid JSON strategy for:\n\n{}",
            self.system_prompt, user_description
        );

        let response = match self.config.provider {
            LlmProvider::DeepSeek | LlmProvider::OpenAI => {
                self.call_openai_compatible(&full_prompt).await?
            }
            LlmProvider::Anthropic => {
                self.call_anthropic(&full_prompt).await?
            }
        };

        let json_str = Self::extract_json(&response);
        
        // Validate JSON
        serde_json::from_str::<serde_json::Value>(&json_str)?;
        
        Ok(json_str)
    }

    async fn call_openai_compatible(&self, prompt: &str) -> Result<String> {
        let mut request_body = json!({
            "model": self.config.model,
            "messages": [
                {"role": "system", "content": self.system_prompt},
                {"role": "user", "content": prompt}
            ],
            "temperature": 0.2,
            "max_tokens": 16384
        });

        // Add JSON response format for providers that support it
        match self.config.provider {
            LlmProvider::OpenAI => {
                request_body["response_format"] = json!({"type": "json_object"});
            }
            LlmProvider::DeepSeek => {
                // DeepSeek supports JSON mode with this format
                request_body["response_format"] = json!({"type": "json_object"});
            } // FIXME: more providers do support it
            _ => {}
        }

        let response = self.client
            .post(self.get_api_url())
            .header("Authorization", format!("Bearer {}", self.config.api_key))
            .header("Content-Type", "application/json")
            .json(&request_body)
            .send()
            .await?;

        if !response.status().is_success() {
            let error_text = response.text().await?;
            anyhow::bail!("API error: {}", error_text);
        }

        let data: Value = response.json().await?;
        let content = data["choices"][0]["message"]["content"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("No content in response"))?;
        
        Ok(content.to_string())
    }

    async fn call_anthropic(&self, prompt: &str) -> Result<String> {
        // Anthropic does suppor support JSON mode directly
        // but this is for non structured output LLM - use prompting reinforcement
        let json_prompt = format!(
            "You MUST respond with ONLY valid JSON. Do not include any explanatory text, markdown formatting, or code blocks. The response must be a single JSON object.\n\n{}",
            prompt
        );

        let response = self.client
            .post(self.get_api_url())
            .header("x-api-key", &self.config.api_key)
            .header("anthropic-version", "2023-06-01")
            .header("Content-Type", "application/json")
            .json(&json!({
                "model": self.config.model,
                "max_tokens": 16384,
                "temperature": 0.2,
                "system": self.system_prompt,
                "messages": [
                    {"role": "user", "content": json_prompt}
                ]
            }))
            .send()
            .await?;

        if !response.status().is_success() {
            let error_text = response.text().await?;
            anyhow::bail!("Anthropic API error: {}", error_text);
        }

        let data: Value = response.json().await?;
        let content = data["content"][0]["text"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("No content in response"))?;
        
        Ok(content.to_string())
    }

    fn extract_json(text: &str) -> String {
        // Try to extract from ```json ... ``` block
        if let Some(start) = text.find("```json") {
            let start = start + 7;
            if let Some(end) = text[start..].find("```") {
                return text[start..start + end].trim().to_string();
            }
        }
        // Try ``` ... ``` without json tag
        if let Some(start) = text.find("```") {
            let start = start + 3;
            if let Some(end) = text[start..].find("```") {
                let candidate = text[start..start + end].trim();
                if candidate.starts_with('{') {
                    return candidate.to_string();
                }
            }
        }
        // Otherwise return as-is
        text.trim().to_string()
    }
}