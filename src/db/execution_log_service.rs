use serde_json::Value;
use sqlx::SqlitePool;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::sync::broadcast;
use uuid::Uuid;

use super::execution_log_repository::ExecutionLogRepository;
use super::strategy_repository::StrategyRepository;

pub struct ExecutionLogService {
    log_repo: Arc<ExecutionLogRepository>,
    strategy_repo: Arc<StrategyRepository>,
    current_executions: Arc<Mutex<HashMap<String, String>>>, // strategy_name -> execution_id
}

impl ExecutionLogService {
    pub fn new(pool: SqlitePool, strategy_repo: Arc<StrategyRepository>) -> Self {
        Self {
            log_repo: Arc::new(ExecutionLogRepository::new(pool)),
            strategy_repo,
            current_executions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn start_listening(&self, event_tx: Arc<broadcast::Sender<String>>) {
        let log_repo = self.log_repo.clone();
        let strategy_repo = self.strategy_repo.clone();
        let current_executions = self.current_executions.clone();
        let mut rx = event_tx.subscribe();

        tokio::spawn(async move {
            while let Ok(event_json) = rx.recv().await {
                if let Ok(event) = serde_json::from_str::<Value>(&event_json) {
                    if let Err(e) =
                        Self::save_event(&log_repo, &strategy_repo, &current_executions, &event)
                            .await
                    {
                        log::error!("Failed to save execution log: {}", e);
                    }
                }
            }
        });
    }

    async fn save_event(
        log_repo: &Arc<ExecutionLogRepository>,
        strategy_repo: &Arc<StrategyRepository>,
        current_executions: &Arc<Mutex<HashMap<String, String>>>,
        event: &Value,
    ) -> Result<(), anyhow::Error> {
        let event_type = event
            .get("type")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown");
        let strategy_name = event.get("strategy").and_then(|v| v.as_str()).unwrap_or("");

        if strategy_name.is_empty() {
            return Ok(());
        }

        // Get or create execution_id
        let execution_id = if event_type == "strategy_start" {
            let new_id = Uuid::new_v4().to_string();
            let mut executions = current_executions.lock().await;
            executions.insert(strategy_name.to_string(), new_id.clone());
            new_id
        } else {
            let executions = current_executions.lock().await;
            executions
                .get(strategy_name)
                .cloned()
                .unwrap_or_else(|| Uuid::new_v4().to_string())
        };

        // Get strategy_id from database
        let strategy_id = if let Ok(Some(stored)) = strategy_repo.find_by_name(strategy_name).await
        {
            stored.id
        } else {
            format!("deleted:{}", strategy_name)
        };

        log_repo
            .log_event(
                &strategy_id,
                strategy_name,
                &execution_id,
                event_type,
                event,
            )
            .await?;

        // Clean up on strategy_complete
        if event_type == "strategy_complete" {
            let mut executions = current_executions.lock().await;
            executions.remove(strategy_name);
        }

        Ok(())
    }
}
