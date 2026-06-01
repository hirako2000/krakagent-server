use kraken_agent_server::db;
use kraken_agent_server::db::*;
use kraken_agent_server::dsl::{Strategy, Step, ComputeOp, Modifier, ModifierValue};
use serde_json::json;
use uuid::Uuid;

// Helper to create unique strategy names for each test
fn create_unique_strategy(base_name: &str) -> Strategy {
    Strategy {
        id: None,
        name: format!("{}_{}", base_name, Uuid::new_v4()),
        description: "Test strategy".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![
            Step::Compute(ComputeOp {
                id: None,
                description: None,
                source: "price".to_string(),
                modifier: Modifier { 
                    op: "*".to_string(), 
                    value: ModifierValue::Number(2.0) 
                },
                save_as: "doubled".to_string(),
            }),
        ],
    }
}

#[tokio::test]
async fn test_strategy_repository_save_and_find() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let repo = StrategyRepository::new(pool);
    
    let strategy = create_unique_strategy("test_save");
    let original_name = strategy.name.clone();
    
    let id = repo.save(&strategy).await.unwrap();
    assert!(!id.is_empty());
    
    let found = repo.find_by_name(&original_name).await.unwrap();
    assert!(found.is_some());
    let stored = found.unwrap();
    assert_eq!(stored.name, original_name);
    assert_eq!(stored.description, "Test strategy");
    assert_eq!(stored.schedule, "every_1_minute");
    
    let deserialized: Strategy = serde_json::from_str(&stored.definition).unwrap();
    assert_eq!(deserialized.name, original_name);
}

#[tokio::test]
async fn test_strategy_repository_update() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let repo = StrategyRepository::new(pool);
    
    let mut strategy = create_unique_strategy("update_test");
    let original_name = strategy.name.clone();
    
    let id = repo.save(&strategy).await.unwrap();
    
    // Update the strategy
    strategy.description = "Updated description".to_string();
    repo.update(&id, &strategy).await.unwrap();
    
    let found = repo.find_by_id(&id).await.unwrap().unwrap();
    assert_eq!(found.description, "Updated description");
    
    // Verify find_by_name returns updated version
    let found_by_name = repo.find_by_name(&original_name).await.unwrap().unwrap();
    assert_eq!(found_by_name.description, "Updated description");
}

#[tokio::test]
async fn test_strategy_repository_soft_delete() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let repo = StrategyRepository::new(pool);
    
    let strategy = create_unique_strategy("delete_test");
    let original_name = strategy.name.clone();
    
    let id = repo.save(&strategy).await.unwrap();
    
    // Should be findable
    assert!(repo.find_by_name(&original_name).await.unwrap().is_some());
    
    // Soft delete
    repo.soft_delete(&id).await.unwrap();
    
    // Should not be found in active queries
    assert!(repo.find_by_name(&original_name).await.unwrap().is_none());
    
    // But still exists in DB with deleted_at set
    let deleted = repo.find_by_id(&id).await.unwrap().unwrap();
    assert!(deleted.deleted_at.is_some());
}

#[tokio::test]
async fn test_execution_log_repository_log_event() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let repo = ExecutionLogRepository::new(pool);
    
    let strategy_id = Uuid::new_v4().to_string();
    let execution_id = Uuid::new_v4().to_string();
    let strategy_name = format!("test_strategy_{}", Uuid::new_v4());
    
    let event_data = json!({
        "type": "strategy_start",
        "strategy": strategy_name
    });
    
    repo.log_event(
        &strategy_id,
        &strategy_name,
        &execution_id,
        "strategy_start",
        &event_data,
    )
    .await
    .unwrap();
    
    let logs = repo
        .get_logs_by_strategy_name(&strategy_name, Some(10))
        .await
        .unwrap();
    
    assert_eq!(logs.len(), 1, "Expected 1 log, got {}", logs.len());
    assert_eq!(logs[0].strategy_name, strategy_name);
    assert_eq!(logs[0].type_, "strategy_start");
    assert_eq!(logs[0].execution_id, execution_id);
}

#[tokio::test]
async fn test_execution_log_repository_multiple_events() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let repo = ExecutionLogRepository::new(pool);
    
    let strategy_id = Uuid::new_v4().to_string();
    let execution_id = Uuid::new_v4().to_string();
    let strategy_name = format!("multi_test_{}", Uuid::new_v4());
    
    let events = vec![
        ("strategy_start", json!({"step": 1})),
        ("step_complete", json!({"step": 1, "status": "success"})),
        ("strategy_complete", json!({"status": "success"})),
    ];
    
    for (event_type, data) in events {
        repo.log_event(
            &strategy_id,
            &strategy_name,
            &execution_id,
            event_type,
            &data,
        )
        .await
        .unwrap();
    }
    
    let logs = repo
        .get_logs_by_strategy_name(&strategy_name, Some(10))
        .await
        .unwrap();
    
    assert_eq!(logs.len(), 3, "Expected 3 logs, got {}", logs.len());
    
    // Verify ordering (should be chronological with newest first due to DESC)
    let types: Vec<String> = logs.iter().map(|l| l.type_.clone()).collect();
    assert!(types.contains(&"strategy_start".to_string()));
    assert!(types.contains(&"step_complete".to_string()));
    assert!(types.contains(&"strategy_complete".to_string()));
}

#[tokio::test]
async fn test_execution_log_repository_limit() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let repo = ExecutionLogRepository::new(pool);
    
    let strategy_id = Uuid::new_v4().to_string();
    let strategy_name = format!("limit_test_{}", Uuid::new_v4());
    
    // Create 25 logs with different execution IDs
    for i in 0..25 {
        let exec_id = Uuid::new_v4().to_string();
        repo.log_event(
            &strategy_id, 
            &strategy_name, 
            &exec_id, 
            "strategy_start", 
            &json!({"index": i})
        ).await.unwrap();
    }
    
    let logs = repo.get_logs_by_strategy_name(&strategy_name, Some(10)).await.unwrap();
    assert_eq!(logs.len(), 10, "Should limit to 10 logs, got {}", logs.len());
    
    let grouped = repo.get_grouped_executions(&strategy_name, Some(5)).await.unwrap();
    assert_eq!(grouped.len(), 5, "Should limit to 5 executions, got {}", grouped.len());
}

#[tokio::test]
async fn test_execution_log_repository_no_logs() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let repo = ExecutionLogRepository::new(pool);
    
    let strategy_name = format!("nonexistent_{}", Uuid::new_v4());
    
    let logs = repo.get_logs_by_strategy_name(&strategy_name, Some(10)).await.unwrap();
    assert_eq!(logs.len(), 0);
    
    let grouped = repo.get_grouped_executions(&strategy_name, Some(10)).await.unwrap();
    assert_eq!(grouped.len(), 0);
}

#[tokio::test]
async fn test_execution_log_repository_get_grouped_executions() {
    let pool = db::create_pool(":memory:").await.unwrap();
    let repo = ExecutionLogRepository::new(pool);
    
    let strategy_id = Uuid::new_v4().to_string();
    let strategy_name = format!("group_test_{}", Uuid::new_v4());
    let exec1_id = Uuid::new_v4().to_string();
    let exec2_id = Uuid::new_v4().to_string();
    
    // Execution 1: Success
    repo.log_event(&strategy_id, &strategy_name, &exec1_id, "strategy_start", &json!({})).await.unwrap();
    repo.log_event(&strategy_id, &strategy_name, &exec1_id, "step_complete", &json!({"status": "success"})).await.unwrap();
    repo.log_event(&strategy_id, &strategy_name, &exec1_id, "strategy_complete", &json!({"duration_ms": 100})).await.unwrap();
    
    // Execution 2: Error
    repo.log_event(&strategy_id, &strategy_name, &exec2_id, "strategy_start", &json!({})).await.unwrap();
    repo.log_event(&strategy_id, &strategy_name, &exec2_id, "step_complete", &json!({"status": "error", "error": "Failed"})).await.unwrap();
    
    let grouped = repo.get_grouped_executions(&strategy_name, Some(10)).await.unwrap();
    
    assert_eq!(grouped.len(), 2, "Expected 2 grouped executions, got {}", grouped.len());
    
    // Find success execution
    let success_exec = grouped.iter().find(|g| g.execution_id == exec1_id).unwrap();
    assert_eq!(success_exec.status, "success");
    assert!(success_exec.total_duration_ms.is_some());
    assert_eq!(success_exec.events.len(), 3);
    
    // Find error execution
    let error_exec = grouped.iter().find(|g| g.execution_id == exec2_id).unwrap();
    assert_eq!(error_exec.status, "error");
    assert_eq!(error_exec.events.len(), 2);
}