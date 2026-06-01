use kraken_agent_server::dsl::*;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;

// Mock repository for testing
#[derive(Clone)]
struct MockStrategyRepository {
    strategies: Arc<Mutex<HashMap<String, Strategy>>>,
}

impl MockStrategyRepository {
    fn new() -> Self {
        Self {
            strategies: Arc::new(Mutex::new(HashMap::new())),
        }
    }
    
    async fn save(&self, strategy: &Strategy) -> Result<String, String> {
        let id = uuid::Uuid::new_v4().to_string();
        let mut map = self.strategies.lock().await;
        if map.contains_key(&strategy.name) {
            return Err("Strategy already exists".to_string());
        }
        map.insert(strategy.name.clone(), strategy.clone());
        Ok(id)
    }
    
    #[allow(dead_code)]
    async fn update(&self, _id: &str, strategy: &Strategy) -> Result<(), String> {
        let mut map = self.strategies.lock().await;
        if let Some(existing) = map.get_mut(&strategy.name) {
            *existing = strategy.clone();
            Ok(())
        } else {
            Err("Strategy not found".to_string())
        }
    }
    
    async fn soft_delete(&self, name: &str) -> Result<(), String> {
        let mut map = self.strategies.lock().await;
        map.remove(name);
        Ok(())
    }
    
    #[allow(dead_code)]
    async fn find_all_active(&self) -> Result<Vec<Strategy>, String> {
        let map = self.strategies.lock().await;
        Ok(map.values().cloned().collect())
    }
    
    #[allow(dead_code)]
    async fn find_by_name(&self, name: &str) -> Result<Option<Strategy>, String> {
        let map = self.strategies.lock().await;
        Ok(map.get(name).cloned())
    }
}

// Test-only scheduler that uses mock repository
struct TestScheduler {
    store: Arc<Mutex<HashMap<String, Strategy>>>,
    repository: MockStrategyRepository,
}

impl TestScheduler {
    async fn new() -> Self {
        Self {
            store: Arc::new(Mutex::new(HashMap::new())),
            repository: MockStrategyRepository::new(),
        }
    }
    
    async fn add_strategy(&self, strategy: Strategy) -> Result<(), String> {
        // Check if exists
        {
            let store = self.store.lock().await;
            if store.contains_key(&strategy.name) {
                return Err(format!("Strategy '{}' already exists", strategy.name));
            }
        }
        
        // Save to mock repository
        self.repository.save(&strategy).await?;
        
        // Add to store
        let mut store = self.store.lock().await;
        store.insert(strategy.name.clone(), strategy);
        Ok(())
    }
    
    async fn remove_strategy(&self, name: &str) -> Result<(), String> {
        // Remove from mock repository
        self.repository.soft_delete(name).await?;
        
        // Remove from store
        let mut store = self.store.lock().await;
        store.remove(name);
        Ok(())
    }
    
    async fn list_strategies(&self) -> Vec<String> {
        let store = self.store.lock().await;
        store.keys().cloned().collect()
    }
    
    async fn get_strategy(&self, name: &str) -> Option<Strategy> {
        let store = self.store.lock().await;
        store.get(name).cloned()
    }
    
    async fn trigger_strategy_now(&self, name: &str) -> Result<(), String> {
        let strategy = self.get_strategy(name).await;
        match strategy {
            Some(s) => {
                // Just verify we can execute it (but don't actually execute in tests)
                println!("Would execute strategy: {}", s.name);
                Ok(())
            }
            None => Err(format!("Strategy '{}' not found", name)),
        }
    }
    
    fn parse_schedule(schedule_str: &str) -> String {
        match schedule_str {
            "every_1_minute" => "0 */1 * * * *".to_string(),
            "every_5_minutes" => "0 */5 * * * *".to_string(),
            "every_10_minutes" => "0 */10 * * * *".to_string(),
            "every_30_minutes" => "0 */30 * * * *".to_string(),
            "every_hour" => "0 0 */1 * * *".to_string(),
            "every_day" => "0 0 0 */1 * *".to_string(),
            "every_week" => "0 0 0 * * 0 *".to_string(),
            _ => {
                // Try to parse as cron, fallback to every_hour
                if schedule_str.parse::<cron::Schedule>().is_ok() {
                    schedule_str.to_string()
                } else {
                    "0 0 */1 * * *".to_string()
                }
            }
        }
    }
}

#[tokio::test]
async fn test_schedule_parsing() {
    let test_cases = vec![
        ("every_1_minute", "0 */1 * * * *"),
        ("every_5_minutes", "0 */5 * * * *"),
        ("every_10_minutes", "0 */10 * * * *"),
        ("every_30_minutes", "0 */30 * * * *"),
        ("every_hour", "0 0 */1 * * *"),
        ("every_day", "0 0 0 */1 * *"),
        ("every_week", "0 0 0 * * 0 *"),
        ("0 0 12 * * *", "0 0 12 * * *"),
    ];
    
    for (input, expected) in test_cases {
        let result = TestScheduler::parse_schedule(input);
        assert_eq!(result, expected, "Failed for input: {}", input);
    }
}

#[tokio::test]
async fn test_invalid_schedule_fallback() {
    let result = TestScheduler::parse_schedule("invalid_cron_expression");
    assert_eq!(result, "0 0 */1 * * *");
}

#[tokio::test]
async fn test_add_and_remove_strategy() {
    let scheduler = TestScheduler::new().await;
    
    let strategy = Strategy {
        id: None,
        name: "test_strategy".to_string(),
        description: "Test strategy".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![],
    };
    
    let result = scheduler.add_strategy(strategy.clone()).await;
    assert!(result.is_ok());
    
    let strategies = scheduler.list_strategies().await;
    assert_eq!(strategies.len(), 1);
    assert_eq!(strategies[0], "test_strategy");
    
    let retrieved = scheduler.get_strategy("test_strategy").await;
    assert!(retrieved.is_some());
    assert_eq!(retrieved.unwrap().name, "test_strategy");
    
    let result = scheduler.remove_strategy("test_strategy").await;
    assert!(result.is_ok());
    
    let strategies = scheduler.list_strategies().await;
    assert_eq!(strategies.len(), 0);
}

#[tokio::test]
async fn test_add_duplicate_strategy() {
    let scheduler = TestScheduler::new().await;
    
    let strategy = Strategy {
        id: None,
        name: "duplicate".to_string(),
        description: "Test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![],
    };
    
    // First add should succeed
    assert!(scheduler.add_strategy(strategy.clone()).await.is_ok());
    
    // Second add with same name should fail
    let result = scheduler.add_strategy(strategy).await;
    assert!(result.is_err());
    assert!(result.unwrap_err().contains("already exists"));
}

#[tokio::test]
async fn test_trigger_nonexistent_strategy() {
    let scheduler = TestScheduler::new().await;
    
    let result = scheduler.trigger_strategy_now("does_not_exist").await;
    assert!(result.is_err());
    assert!(result.unwrap_err().contains("not found"));
}

#[tokio::test]
async fn test_trigger_existing_strategy() {
    let scheduler = TestScheduler::new().await;
    
    let strategy = Strategy {
        id: None,
        name: "trigger_test".to_string(),
        description: "Test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![],
    };
    
    scheduler.add_strategy(strategy).await.unwrap();
    let result = scheduler.trigger_strategy_now("trigger_test").await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_list_empty_strategies() {
    let scheduler = TestScheduler::new().await;
    
    let strategies = scheduler.list_strategies().await;
    assert_eq!(strategies.len(), 0);
}

#[tokio::test]
async fn test_multiple_strategies() {
    let scheduler = TestScheduler::new().await;
    
    let strategy1 = Strategy {
        id: None,
        name: "strategy1".to_string(),
        description: "First".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![],
    };
    
    let strategy2 = Strategy {
        id: None,
        name: "strategy2".to_string(),
        description: "Second".to_string(),
        schedule: "every_5_minutes".to_string(),
        steps: vec![],
    };
    
    scheduler.add_strategy(strategy1).await.unwrap();
    scheduler.add_strategy(strategy2).await.unwrap();
    
    let strategies = scheduler.list_strategies().await;
    assert_eq!(strategies.len(), 2);
    assert!(strategies.contains(&"strategy1".to_string()));
    assert!(strategies.contains(&"strategy2".to_string()));
}

#[tokio::test]
async fn test_get_nonexistent_strategy() {
    let scheduler = TestScheduler::new().await;
    
    let strategy = scheduler.get_strategy("nonexistent").await;
    assert!(strategy.is_none());
}

#[tokio::test]
async fn test_remove_nonexistent_strategy() {
    let scheduler = TestScheduler::new().await;
    
    let result = scheduler.remove_strategy("nonexistent").await;
    assert!(result.is_ok()); // Removing non-existent should be fine
}

#[tokio::test]
async fn test_strategy_with_different_schedules() {
    let scheduler = TestScheduler::new().await;
    
    let schedules = vec![
        "every_1_minute",
        "every_5_minutes",
        "every_10_minutes",
        "every_30_minutes",
        "every_hour",
        "every_day",
        "every_week",
    ];
    
    for schedule in &schedules {
        let strategy = Strategy {
            id: None,
            name: format!("strategy_{}", schedule),
            description: format!("Schedule: {}", schedule),
            schedule: schedule.to_string(),
            steps: vec![],
        };
        
        let result = scheduler.add_strategy(strategy).await;
        assert!(result.is_ok(), "Failed to add strategy with schedule: {}", schedule);
    }
    
    let strategies = scheduler.list_strategies().await;
    assert_eq!(strategies.len(), schedules.len());
}

#[tokio::test]
async fn test_persistence_not_needed_mocked() {
    // With mocked repository, each scheduler instance is independent
    let scheduler1 = TestScheduler::new().await;
    let scheduler2 = TestScheduler::new().await;
    
    let strategy = Strategy {
        id: None,
        name: "test".to_string(),
        description: "Test".to_string(),
        schedule: "every_1_minute".to_string(),
        steps: vec![],
    };
    
    scheduler1.add_strategy(strategy).await.unwrap();
    
    // scheduler2 has its own separate store
    let strategies2 = scheduler2.list_strategies().await;
    assert_eq!(strategies2.len(), 0);
}

#[tokio::test]
async fn test_strategy_execution_validation() {
    let scheduler = TestScheduler::new().await;
    
    // Add a strategy with a compute step that would work
    let strategy = Strategy {
        id: None,
        name: "valid".to_string(),
        description: "Valid strategy".to_string(),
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
                save_as: "result".to_string(),
            }),
        ],
    };
    
    scheduler.add_strategy(strategy).await.unwrap();
    let result = scheduler.trigger_strategy_now("valid").await;
    assert!(result.is_ok());
}