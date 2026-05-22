use sqlx::{SqlitePool, Row};
use anyhow::Result;
use chrono::Utc;
use crate::dsl::Strategy;

pub struct StrategyRepository {
    pool: SqlitePool,
}

impl StrategyRepository {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }
    
    pub async fn save(&self, strategy: &Strategy) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let definition = serde_json::to_string(strategy)?;
        
        // Use sqlx::query with manual binding instead of query! macro
        sqlx::query(
            r#"
            INSERT OR REPLACE INTO strategies (name, schedule, definition, created_at, updated_at)
            VALUES (?, ?, ?, COALESCE((SELECT created_at FROM strategies WHERE name = ?), ?), ?)
            "#
        )
        .bind(&strategy.name)
        .bind(&strategy.schedule)
        .bind(&definition)
        .bind(&strategy.name)
        .bind(&now)
        .bind(&now)
        .execute(&self.pool)
        .await?;
        
        Ok(())
    }
    
    pub async fn delete(&self, name: &str) -> Result<()> {
        sqlx::query("DELETE FROM strategies WHERE name = ?")
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
    
    pub async fn find_all(&self) -> Result<Vec<Strategy>> {
        let rows = sqlx::query("SELECT definition FROM strategies")
            .fetch_all(&self.pool)
            .await?;
        
        let mut strategies = Vec::new();
        for row in rows {
            let definition: String = row.get(0);
            if let Ok(strategy) = serde_json::from_str(&definition) {
                strategies.push(strategy);
            }
        }
        Ok(strategies)
    }
    
    pub async fn find_by_name(&self, name: &str) -> Result<Option<Strategy>> {
        let row = sqlx::query("SELECT definition FROM strategies WHERE name = ?")
            .bind(name)
            .fetch_optional(&self.pool)
            .await?;
        
        match row {
            Some(row) => {
                let definition: String = row.get(0);
                Ok(serde_json::from_str(&definition)?)
            }
            None => Ok(None),
        }
    }
}