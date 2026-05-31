use anyhow::Result;
use cron::Schedule;
use sqlx::sqlite::SqlitePool;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio::sync::Mutex;
use tokio::time::Duration;

use super::executor::Executor;
use super::models::{Strategy, StrategyStore};
use crate::db::strategy_repository::StrategyRepository;

pub struct StrategyScheduler {
    store: Arc<Mutex<StrategyStore>>,
    handles: Arc<Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>,
    repository: Arc<StrategyRepository>,
    broadcaster: Arc<broadcast::Sender<String>>,
}

impl StrategyScheduler {
    pub async fn new(pool: SqlitePool, broadcaster: Arc<broadcast::Sender<String>>) -> Self {
        let repository = Arc::new(StrategyRepository::new(pool));

        // Load existing strategies from database
        let store = Arc::new(Mutex::new(StrategyStore::new()));
        if let Ok(stored_strategies) = repository.find_all_active().await {
            let mut store_guard = store.lock().await;
            for stored in stored_strategies {
                if let Ok(strategy) = serde_json::from_str::<Strategy>(&stored.definition) {
                    let _ = store_guard.add(strategy);
                }
            }
        }

        let scheduler = Self {
            store,
            handles: Arc::new(Mutex::new(HashMap::new())),
            repository,
            broadcaster,
        };

        // Reschedule all loaded strategies
        scheduler.reschedule_all().await;

        scheduler
    }

    async fn reschedule_all(&self) {
        // Get owned strategies (not references)
        let strategies = {
            let store_guard = self.store.lock().await;
            store_guard.list()
        };

        for strategy in strategies {
            let schedule_str = strategy.schedule.clone();
            let _ = self.schedule_strategy(strategy, schedule_str).await;
        }
    }

    pub async fn add_strategy(&self, strategy: Strategy) -> Result<()> {
        let schedule_str = strategy.schedule.clone();
        println!(
            "[DEBUG] Adding strategy: {} with schedule: {}",
            strategy.name, schedule_str
        );

        // to database first (this creates the UUID)
        let strategy_id = self.repository.save(&strategy).await?;
        println!("[DEBUG] Strategy saved with ID: {}", strategy_id);

        // in-memory store
        {
            let mut store = self.store.lock().await;
            store
                .add(strategy.clone())
                .map_err(|e| anyhow::anyhow!(e))?;
        }

        // Start scheduler for this strategy
        println!("[DEBUG] Scheduling strategy: {}", strategy.name);
        self.schedule_strategy(strategy, schedule_str).await?;

        Ok(())
    }

    async fn schedule_strategy(&self, strategy: Strategy, schedule_str: String) -> Result<()> {
        let strategy_name = strategy.name.clone();
        let repository = Arc::clone(&self.repository);
        let broadcaster = Arc::clone(&self.broadcaster);
        let schedule = Self::parse_schedule(&schedule_str);

        println!(
            "[DEBUG] Schedule parsed for {}: {:?}",
            strategy_name, schedule
        );

        let handle_name = strategy_name.clone();

        let handle = tokio::spawn(async move {
            let mut upcoming = schedule.upcoming(chrono::Utc);

            println!("[DEBUG] Scheduler started for: {}", strategy_name);

            loop {
                let next_tick = upcoming.next();
                println!("[DEBUG] Next tick for {}: {:?}", strategy_name, next_tick);

                match next_tick {
                    Some(next) => {
                        let now = chrono::Utc::now();
                        let duration_until_next = if next > now {
                            let duration = (next - now).to_std().unwrap_or(Duration::from_secs(0));
                            Duration::from_secs(duration.as_secs())
                        } else {
                            Duration::from_secs(0)
                        };

                        println!(
                            "[DEBUG] Sleeping for {} seconds for {}",
                            duration_until_next.as_secs(),
                            strategy_name
                        );
                        tokio::time::sleep(duration_until_next).await;

                        println!("[DEBUG] Executing strategy: {}", strategy_name);
                        let stored_strategy = match repository.find_by_name(&strategy_name).await {
                            Ok(Some(s)) => s,
                            Ok(None) => {
                                println!(
                                    "[DEBUG] Strategy '{}' not found, stopping",
                                    strategy_name
                                );
                                break;
                            }
                            Err(e) => {
                                println!(
                                    "[DEBUG] Error loading strategy '{}': {}",
                                    strategy_name, e
                                );
                                continue;
                            }
                        };

                        // Convert StoredStrategy to Strategy
                        if let Ok(strategy_to_run) = serde_json::from_str::<Strategy>(&stored_strategy.definition) {
                            let mut executor = Executor::with_broadcaster(broadcaster.clone());
                            if let Err(e) = executor.execute_strategy(&strategy_to_run) {
                                println!("[DEBUG] Failed to execute: {}", e);
                            }
                        } else {
                            println!("[DEBUG] Failed to deserialize strategy: {}", strategy_name);
                        }
                    }
                    None => {
                        println!("[DEBUG] Invalid schedule for {}", strategy_name);
                        break;
                    }
                }
            }
        });

        let mut handles = self.handles.lock().await;
        handles.insert(handle_name, handle);

        Ok(())
    }

    pub fn parse_schedule(schedule_str: &str) -> Schedule {
        match schedule_str {
            "every_1_minute" => Schedule::from_str("0 */1 * * * *").expect("valid cron"),
            "every_5_minutes" => Schedule::from_str("0 */5 * * * *").expect("valid cron"),
            "every_10_minutes" => Schedule::from_str("0 */10 * * * *").expect("valid cron"),
            "every_30_minutes" => Schedule::from_str("0 */30 * * * *").expect("valid cron"),
            "every_hour" => Schedule::from_str("0 0 */1 * * *").expect("valid cron"),
            "every_day" => Schedule::from_str("0 0 0 */1 * *").expect("valid cron"),
            "every_week" => Schedule::from_str("0 0 0 * * 0 *").expect("valid cron"),
            _ => match Schedule::from_str(schedule_str) {
                Ok(schedule) => schedule,
                Err(e) => {
                    log::error!(
                        "Invalid cron expression '{}': {}, using default (every hour)",
                        schedule_str,
                        e
                    );
                    Schedule::from_str("0 0 */1 * * *").expect("valid cron")
                }
            },
        }
    }

    pub async fn remove_strategy(&self, name: &str) -> Result<()> {
        // First find the strategy by name to get its ID
        // FIXME: this is not robust as can have dupe names
        // prevent duplicate names, or always use UUID
        if let Some(stored) = self.repository.find_by_name(name).await? {
            // Soft delete from database
            self.repository.soft_delete(&stored.id).await?;
        }

        // Remove from in-memory store
        {
            let mut store = self.store.lock().await;
            store.remove(name);
        }

        // Abort the scheduled task
        let mut handles = self.handles.lock().await;
        if let Some(handle) = handles.remove(name) {
            handle.abort();
        }

        Ok(())
    }

    pub async fn list_strategies(&self) -> Vec<String> {
        let store_guard = self.store.lock().await;
        store_guard.list().iter().map(|s| s.name.clone()).collect()
    }

    pub async fn get_strategy(&self, name: &str) -> Option<Strategy> {
        // Try memory first, then database
        {
            let store_guard = self.store.lock().await;
            if let Some(s) = store_guard.get(name) {
                return Some(s.clone());
            }
        }

        // Fallback to database - convert StoredStrategy to Strategy
        if let Ok(Some(stored)) = self.repository.find_by_name(name).await {
            if let Ok(strategy) = serde_json::from_str::<Strategy>(&stored.definition) {
                return Some(strategy);
            }
        }
        
        None
    }

    pub async fn trigger_strategy_now(&self, name: &str) -> Result<()> {
        let strategy = self.get_strategy(name).await;

        if let Some(s) = strategy {
            let mut executor = Executor::with_broadcaster(Arc::clone(&self.broadcaster));
            executor.execute_strategy(&s)?;
            Ok(())
        } else {
            Err(anyhow::anyhow!("Strategy '{}' not found", name))
        }
    }
}