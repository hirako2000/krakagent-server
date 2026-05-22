use sqlx::{SqlitePool, Row};
use anyhow::Result;
use chrono::Utc;
use uuid::Uuid;
use crate::dsl::Strategy;

#[derive(Debug, Clone)]
pub struct StoredStrategy {
    pub id: String,
    pub name: String,
    pub description: String,
    pub schedule: String,
    pub definition: String,
    pub created_at: String,
    pub updated_at: String,
    pub deleted_at: Option<String>,
}

pub struct StrategyRepository {
    pool: SqlitePool,
}

impl StrategyRepository {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }
    
    pub async fn save(&self, strategy: &Strategy) -> Result<String> {
        let now = Utc::now().to_rfc3339();
        let definition = serde_json::to_string(strategy)?;
        let id = Uuid::new_v4().to_string();
        
        sqlx::query(
            r#"
            INSERT INTO strategies (id, name, description, schedule, definition, created_at, updated_at, deleted_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, NULL)
            "#
        )
        .bind(&id)
        .bind(&strategy.name)
        .bind(&strategy.description)
        .bind(&strategy.schedule)
        .bind(&definition)
        .bind(&now)
        .bind(&now)
        .execute(&self.pool)
        .await?;
        
        Ok(id)
    }
    
    pub async fn update(&self, id: &str, strategy: &Strategy) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let definition = serde_json::to_string(strategy)?;
        
        sqlx::query(
            r#"
            UPDATE strategies 
            SET name = ?, description = ?, schedule = ?, definition = ?, updated_at = ?
            WHERE id = ? AND deleted_at IS NULL
            "#
        )
        .bind(&strategy.name)
        .bind(&strategy.description)
        .bind(&strategy.schedule)
        .bind(&definition)
        .bind(&now)
        .bind(id)
        .execute(&self.pool)
        .await?;
        
        Ok(())
    }
    
    pub async fn soft_delete(&self, id: &str) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        
        sqlx::query(
            r#"
            UPDATE strategies 
            SET deleted_at = ? 
            WHERE id = ? AND deleted_at IS NULL
            "#
        )
        .bind(&now)
        .bind(id)
        .execute(&self.pool)
        .await?;
        
        Ok(())
    }
    
    pub async fn find_all_active(&self) -> Result<Vec<StoredStrategy>> {
        let rows = sqlx::query(
            "SELECT id, name, description, schedule, definition, created_at, updated_at, deleted_at 
             FROM strategies WHERE deleted_at IS NULL"
        )
        .fetch_all(&self.pool)
        .await?;
        
        let mut strategies = Vec::new();
        for row in rows {
            strategies.push(StoredStrategy {
                id: row.get(0),
                name: row.get(1),
                description: row.get(2),
                schedule: row.get(3),
                definition: row.get(4),
                created_at: row.get(5),
                updated_at: row.get(6),
                deleted_at: row.get(7),
            });
        }
        Ok(strategies)
    }
    
    pub async fn find_by_name(&self, name: &str) -> Result<Option<StoredStrategy>> {
        let row = sqlx::query(
            "SELECT id, name, description, schedule, definition, created_at, updated_at, deleted_at 
             FROM strategies WHERE name = ? AND deleted_at IS NULL"
        )
        .bind(name)
        .fetch_optional(&self.pool)
        .await?;
        
        match row {
            Some(row) => Ok(Some(StoredStrategy {
                id: row.get(0),
                name: row.get(1),
                description: row.get(2),
                schedule: row.get(3),
                definition: row.get(4),
                created_at: row.get(5),
                updated_at: row.get(6),
                deleted_at: row.get(7),
            })),
            None => Ok(None),
        }
    }
    
    pub async fn find_by_id(&self, id: &str) -> Result<Option<StoredStrategy>> {
        let row = sqlx::query(
            "SELECT id, name, description, schedule, definition, created_at, updated_at, deleted_at 
             FROM strategies WHERE id = ?"
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        
        match row {
            Some(row) => Ok(Some(StoredStrategy {
                id: row.get(0),
                name: row.get(1),
                description: row.get(2),
                schedule: row.get(3),
                definition: row.get(4),
                created_at: row.get(5),
                updated_at: row.get(6),
                deleted_at: row.get(7),
            })),
            None => Ok(None),
        }
    }
}