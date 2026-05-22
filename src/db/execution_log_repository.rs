use sqlx::{SqlitePool, Row};
use anyhow::Result;
use chrono::Utc;
use uuid::Uuid;
use serde_json::Value;
use std::collections::HashMap;
use serde::Serialize;

#[derive(Debug, Clone)]
pub struct ExecutionLog {
    pub id: String,
    pub strategy_id: String,
    pub strategy_name: String,
    pub execution_id: String,
    pub event_type: String,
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
    
    pub async fn log_event(&self, strategy_id: &str, strategy_name: &str, execution_id: &str, 
                           event_type: &str, data: &Value) -> Result<()> {
        let id = Uuid::new_v4().to_string();
        let now = Utc::now().to_rfc3339();
        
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
            (id, strategy_id, strategy_name, execution_id, event_type, step_index, total_steps, 
             description, status, error, duration_ms, schedule, raw_data, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#
        )
        .bind(&id)
        .bind(strategy_id)
        .bind(strategy_name)
        .bind(execution_id)
        .bind(event_type)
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
    
    pub async fn get_logs_by_strategy(&self, strategy_id: &str, limit: Option<i32>) -> Result<Vec<ExecutionLog>> {
        let limit_val = limit.unwrap_or(100);
        let rows = sqlx::query(
            "SELECT id, strategy_id, strategy_name, execution_id, event_type, step_index, total_steps,
                    description, status, error, duration_ms, schedule, raw_data, created_at
             FROM execution_logs 
             WHERE strategy_id = ?
             ORDER BY created_at DESC
             LIMIT ?"
        )
        .bind(strategy_id)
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
                event_type: row.get(4),
                step_index: row.get(5),
                total_steps: row.get(6),
                description: row.get(7),
                status: row.get(8),
                error: row.get(9),
                duration_ms: row.get(10),
                schedule: row.get(11),
                raw_data: row.get(12),
                created_at: row.get(13),
            });
        }
        Ok(logs)
    }
    
    pub async fn get_logs_by_strategy_name(&self, strategy_name: &str, limit: Option<i32>) -> Result<Vec<ExecutionLog>> {
    let limit_val = limit.unwrap_or(100);
    println!("[DEBUG] Querying execution_logs for strategy_name: {}, limit: {}", strategy_name, limit_val);
    
    let rows = sqlx::query(
        "SELECT id, strategy_id, strategy_name, execution_id, event_type, step_index, total_steps,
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
    
    println!("[DEBUG] Found {} rows for strategy_name: {}", rows.len(), strategy_name);
    
    let mut logs = Vec::new();
    for row in rows {
        logs.push(ExecutionLog {
            id: row.get(0),
            strategy_id: row.get(1),
            strategy_name: row.get(2),
            execution_id: row.get(3),
            event_type: row.get(4),
            step_index: row.get(5),
            total_steps: row.get(6),
            description: row.get(7),
            status: row.get(8),
            error: row.get(9),
            duration_ms: row.get(10),
            schedule: row.get(11),
            raw_data: row.get(12),
            created_at: row.get(13),
        });
    }
    Ok(logs)
}
    
    pub async fn get_grouped_executions(&self, strategy_name: &str, limit: Option<i32>) -> Result<Vec<GroupedExecution>> {
        let logs = self.get_logs_by_strategy_name(strategy_name, limit).await?;
        
        let mut executions: HashMap<String, Vec<ExecutionLog>> = HashMap::new();
        
        for log in logs {
            executions.entry(log.execution_id.clone()).or_insert_with(Vec::new).push(log);
        }
        
        let mut grouped = Vec::new();
        for (execution_id, events) in executions {
            let start_time = events.iter()
                .find(|e| e.event_type == "strategy_start")
                .map(|e| e.created_at.clone());
            
            let end_time = events.iter()
                .find(|e| e.event_type == "strategy_complete")
                .map(|e| e.created_at.clone());
            
            let total_duration_ms = events.iter()
                .find(|e| e.event_type == "strategy_complete")
                .and_then(|e| e.duration_ms)
                .map(|v| v as i64);
            
            let has_error = events.iter().any(|e| e.status == Some("error".to_string()));
            let status = if has_error { "error" } else { "success" };
            
            let event_values: Vec<Value> = events.iter().map(|e| {
                serde_json::json!({
                    "event_type": e.event_type,
                    "step_index": e.step_index,
                    "total_steps": e.total_steps,
                    "description": e.description,
                    "status": e.status,
                    "error": e.error,
                    "duration_ms": e.duration_ms,
                    "timestamp": e.created_at
                })
            }).collect();
            
            grouped.push(GroupedExecution {
                execution_id,
                start_time,
                end_time,
                total_duration_ms,
                status: status.to_string(),
                events: event_values,
            });
        }
        
        // Sort by start_time descending (most recent first)
        grouped.sort_by(|a, b| {
            b.start_time.cmp(&a.start_time)
        });
        
        Ok(grouped)
    }
}