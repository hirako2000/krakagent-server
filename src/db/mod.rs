use anyhow::Result;
use sqlx::sqlite::{SqlitePool, SqlitePoolOptions};

pub mod execution_log_repository;
pub mod execution_log_service;
pub mod strategy_repository;

pub use execution_log_repository::ExecutionLogRepository;
pub use execution_log_service::ExecutionLogService;
pub use strategy_repository::StrategyRepository;

pub async fn create_pool(database_url: &str) -> Result<SqlitePool> {
    let connection_string = if database_url == ":memory:" {
        // Use SQLite's in-memory database - no file created
        // tests do that. prod creates a file.
        "sqlite::memory:".to_string()
    } else {
        // For file-based databases, use absolute path
        let current_dir = std::env::current_dir()?;
        let db_path = current_dir.join(database_url);
        let db_path_str = db_path.to_str().unwrap();
        
        println!("Current working directory: {:?}", current_dir);
        println!("Attempting to open database at: {}", db_path_str);
        
        format!("sqlite://{}?mode=rwc", db_path_str)
    };

    println!("Connection string: {}", connection_string);

    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect(&connection_string)
        .await?;

    println!("Connected to database!");

    // Run migrations
    sqlx::query(
        r#"
        -- Strategies table with soft delete
        CREATE TABLE IF NOT EXISTS strategies (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            description TEXT NOT NULL,
            schedule TEXT NOT NULL,
            definition TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            deleted_at TEXT
        );
        
        -- Create unique index for active strategies only
        CREATE UNIQUE INDEX IF NOT EXISTS idx_active_strategies_name 
        ON strategies(name) WHERE deleted_at IS NULL;
        
        -- Execution logs table
        CREATE TABLE IF NOT EXISTS execution_logs (
            id TEXT PRIMARY KEY,
            strategy_id TEXT NOT NULL,
            strategy_name TEXT NOT NULL,
            execution_id TEXT NOT NULL,
            type TEXT NOT NULL,                     -- Event type: strategy_start, step_complete, etc.
            step_type TEXT,                         -- DSL step type: command, if, compute, etc.
            step_index INTEGER,
            total_steps INTEGER,
            description TEXT,
            status TEXT,
            error TEXT,
            duration_ms INTEGER,
            schedule TEXT,
            raw_data TEXT,
            created_at TEXT NOT NULL
        );
        
        -- Indexes for performance
        CREATE INDEX IF NOT EXISTS idx_execution_logs_strategy_id ON execution_logs(strategy_id);
        CREATE INDEX IF NOT EXISTS idx_execution_logs_execution_id ON execution_logs(execution_id);
        CREATE INDEX IF NOT EXISTS idx_execution_logs_created_at ON execution_logs(created_at DESC);
        CREATE INDEX IF NOT EXISTS idx_execution_logs_strategy_name ON execution_logs(strategy_name);
        "#,
    )
    .execute(&pool)
    .await?;
    
    Ok(pool)
}