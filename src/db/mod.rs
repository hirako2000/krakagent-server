use sqlx::sqlite::{SqlitePool, SqlitePoolOptions};
use anyhow::Result;

pub mod strategy_repository;

pub async fn create_pool(database_url: &str) -> Result<SqlitePool> {
    // Get absolute path
    let current_dir = std::env::current_dir()?;
    let db_path = current_dir.join(database_url);
    let db_path_str = db_path.to_str().unwrap();
    
    println!("Current working directory: {:?}", current_dir);
    println!("Attempting to open database at: {}", db_path_str);
    
    // Use the absolute file URI format
    let connection_string = format!("sqlite://{}?mode=rwc", db_path_str);
    println!("Connection string: {}", connection_string);
    
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&connection_string)
        .await?;
    
    println!("Connected to database!");
    
    // Run migrations
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS strategies (
            name TEXT PRIMARY KEY,
            schedule TEXT NOT NULL,
            definition TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        "#,
    )
    .execute(&pool)
    .await?;
    
    Ok(pool)
}