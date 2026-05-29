use anyhow::Result;
use chrono::Utc;
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{Row, SqlitePool};
use std::collections::HashMap;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct ExecutionLog {
    pub id: String,
    pub strategy_id: String,
    pub strategy_name: String,
    pub execution_id: String,
    pub type_: String,  // Event type: strategy_start, step_complete, strategy_complete
    pub step_type: Option<String>,  // DSL step type: command, if, compute, etc.
    pub step_index: Option<i32>,
    pub total_steps: Option<i32>,
    pub description: Option<String>,
    pub status: Option<String>,
    pub error: Option<String>,
    pub duration_ms: Option<i32>,
    pub schedule: Option<String>,
    pub raw_data: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct GroupedExecution {
    pub execution_id: String,
    pub start_time: Option<String>,
    pub end_time: Option<String>,
    pub total_duration_ms: Option<i64>,
    pub status: String,
    pub events: Vec<Value>,
}

pub struct ExecutionLogRepository {
    pool: SqlitePool,
}

impl ExecutionLogRepository {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    pub async fn log_event(
        &self,
        strategy_id: &str,
        strategy_name: &str,
        execution_id: &str,
        type_: &str,
        data: &Value,
    ) -> Result<()> {
        let id = Uuid::new_v4().to_string();
        let now = Utc::now().to_rfc3339();

        let step_type = data.get("step_type").and_then(|v| v.as_str()).map(|s| s.to_string());
        let step_index = data.get("step_index").and_then(|v| v.as_i64()).map(|v| v as i32);
        let total_steps = data.get("total_steps").and_then(|v| v.as_i64()).map(|v| v as i32);
        let description = data.get("description").and_then(|v| v.as_str()).map(|s| s.to_string());
        let status = data.get("status").and_then(|v| v.as_str()).map(|s| s.to_string());
        let error = data.get("error").and_then(|v| v.as_str()).map(|s| s.to_string());
        let duration_ms = data.get("duration_ms").and_then(|v| v.as_i64()).map(|v| v as i32);
        let schedule = data.get("schedule").and_then(|v| v.as_str()).map(|s| s.to_string());
        let raw_data = Some(data.to_string());

        sqlx::query(
            r#"
            INSERT INTO execution_logs 
            (id, strategy_id, strategy_name, execution_id, type, step_type, step_index, total_steps, 
             description, status, error, duration_ms, schedule, raw_data, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&id)
        .bind(strategy_id)
        .bind(strategy_name)
        .bind(execution_id)
        .bind(type_)
        .bind(step_type)
        .bind(step_index)
        .bind(total_steps)
        .bind(description)
        .bind(status)
        .bind(error)
        .bind(duration_ms)
        .bind(schedule)
        .bind(raw_data)
        .bind(&now)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_logs_by_strategy_name(
        &self,
        strategy_name: &str,
        limit: Option<i32>,
    ) -> Result<Vec<ExecutionLog>> {
        let limit_val = limit.unwrap_or(100);

        let rows = sqlx::query(
            "SELECT id, strategy_id, strategy_name, execution_id, type, step_type, step_index, total_steps,
                    description, status, error, duration_ms, schedule, raw_data, created_at
             FROM execution_logs 
             WHERE strategy_name = ?
             ORDER BY created_at DESC
             LIMIT ?"
        )
        .bind(strategy_name)
        .bind(limit_val)
        .fetch_all(&self.pool)
        .await?;

        let mut logs = Vec::new();
        for row in rows {
            logs.push(ExecutionLog {
                id: row.get(0),
                strategy_id: row.get(1),
                strategy_name: row.get(2),
                execution_id: row.get(3),
                type_: row.get(4),
                step_type: row.get(5),
                step_index: row.get(6),
                total_steps: row.get(7),
                description: row.get(8),
                status: row.get(9),
                error: row.get(10),
                duration_ms: row.get(11),
                schedule: row.get(12),
                raw_data: row.get(13),
                created_at: row.get(14),
            });
        }
        Ok(logs)
    }

    pub async fn get_grouped_executions(
        &self,
        strategy_name: &str,
        limit: Option<i32>,
    ) -> Result<Vec<GroupedExecution>> {
        let limit_val = limit.unwrap_or(100);

        let rows = sqlx::query(
            "SELECT execution_id, MIN(created_at) as start_time
             FROM execution_logs 
             WHERE strategy_name = ?
             GROUP BY execution_id
             ORDER BY start_time DESC
             LIMIT ?",
        )
        .bind(strategy_name)
        .bind(limit_val)
        .fetch_all(&self.pool)
        .await?;

        let mut execution_ids = Vec::new();
        for row in rows {
            let execution_id: String = row.get(0);
            execution_ids.push(execution_id);
        }

        if execution_ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut all_logs = Vec::new();
        for execution_id in &execution_ids {
            let logs = sqlx::query(
                "SELECT id, strategy_id, strategy_name, execution_id, type, step_type, step_index, total_steps,
                        description, status, error, duration_ms, schedule, raw_data, created_at
                 FROM execution_logs 
                 WHERE execution_id = ?
                 ORDER BY created_at ASC"
            )
            .bind(execution_id)
            .fetch_all(&self.pool)
            .await?;

            for row in logs {
                all_logs.push(row);
            }
        }

        let mut executions: HashMap<String, Vec<ExecutionLog>> = HashMap::new();
        for row in all_logs {
            let log = ExecutionLog {
                id: row.get(0),
                strategy_id: row.get(1),
                strategy_name: row.get(2),
                execution_id: row.get(3),
                type_: row.get(4),
                step_type: row.get(5),
                step_index: row.get(6),
                total_steps: row.get(7),
                description: row.get(8),
                status: row.get(9),
                error: row.get(10),
                duration_ms: row.get(11),
                schedule: row.get(12),
                raw_data: row.get(13),
                created_at: row.get(14),
            };
            executions
                .entry(log.execution_id.clone())
                .or_insert_with(Vec::new)
                .push(log);
        }

        let mut grouped = Vec::new();
        for execution_id in execution_ids {
            if let Some(events) = executions.get(&execution_id) {
                let start_time = events
                    .iter()
                    .find(|e| e.type_ == "strategy_start")
                    .map(|e| e.created_at.clone());

                let end_time = events
                    .iter()
                    .find(|e| e.type_ == "strategy_complete")
                    .map(|e| e.created_at.clone());

                let total_duration_ms = events
                    .iter()
                    .find(|e| e.type_ == "strategy_complete")
                    .and_then(|e| e.duration_ms)
                    .map(|v| v as i64);

                let has_error = events.iter().any(|e| e.status == Some("error".to_string()));
                let status = if has_error { "error" } else { "success" };

                let event_values: Vec<Value> = events
                    .iter()
                    .map(|e| {
                        if let Some(ref raw_data) = e.raw_data {
                            if let Ok(mut full_event) = serde_json::from_str::<Value>(raw_data) {
                                // Ensure showDetails property exists for UI
                                if !full_event.as_object().unwrap().contains_key("showDetails") {
                                    full_event.as_object_mut().unwrap().insert("showDetails".to_string(), json!(false));
                                }
                                return full_event;
                            }
                        }
                        // Fallback to constructing from fields if raw_data is missing
                        serde_json::json!({
                            "type": e.type_,
                            "step_type": e.step_type,
                            "step_index": e.step_index,
                            "total_steps": e.total_steps,
                            "description": e.description,
                            "status": e.status,
                            "error": e.error,
                            "duration_ms": e.duration_ms,
                            "timestamp": e.created_at,
                            "strategy": e.strategy_name,
                            "showDetails": false
                        })
                    })
                    .collect();


                grouped.push(GroupedExecution {
                    execution_id: execution_id.clone(),
                    start_time,
                    end_time,
                    total_duration_ms,
                    status: status.to_string(),
                    events: event_values,
                });
            }
        }

        Ok(grouped)
    }
}