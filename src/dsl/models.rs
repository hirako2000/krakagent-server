use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// ============================================================================
// Strategy Root
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Strategy {
    pub id: Option<String>,
    pub name: String,
    pub description: String,
    pub schedule: String,
    pub steps: Vec<Step>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Step {
    Command(CommandStep),
    First(FirstOp),
    Last(LastOp),
    Field(FieldOp),
    Aggregate(AggregateOp),
    Compute(ComputeOp),
    If(IfStep),
    Filter(FilterOp),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandStep {
    pub id: Option<String>,
    pub description: Option<String>,
    pub condition: Option<String>,
    pub command: Vec<String>,
    pub save_output_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FirstOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub source: String,
    pub save_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LastOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub source: String,
    pub save_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub source: String,
    pub path: Vec<String>,
    pub save_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggregateOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub source: String,
    pub field: String,
    pub agg: String,
    pub save_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub source: String,
    pub modifier: Modifier,
    pub save_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IfStep {
    pub id: Option<String>,
    pub description: Option<String>,
    pub condition: Condition,
    pub save_output_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilterOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub source: String,
    pub path: Vec<String>,
    pub condition: FilterCondition,
    pub save_as: String,
}

// ============================================================================
// Condition Types
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Condition {
    Binary(BinaryCondition),
    And(AndCondition),
    Or(OrCondition),
    Variable(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BinaryCondition {
    pub left: String,
    pub op: String,
    pub right: RightValue,
    pub modifier: Option<Modifier>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AndCondition {
    pub conditions: Vec<Condition>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrCondition {
    pub conditions: Vec<Condition>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RightValue {
    Variable(String),
    Number(f64),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Modifier {
    pub op: String,
    pub value: ModifierValue,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ModifierValue {
    Number(f64),
    Variable(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilterCondition {
    pub field: String,
    pub op: String,
    pub value: FilterValue,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum FilterValue {
    String(String),
    Number(f64),
    Bool(bool),
}

// ============================================================================
// Action Types - Keep for compatibility but not used directly
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Action {
    Command(CommandAction),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandAction {
    pub description: Option<String>,
    pub command: Vec<String>,
}

// ============================================================================
// Strategy Storage
// ============================================================================

#[derive(Debug, Clone, Default)]
pub struct StrategyStore {
    strategies: HashMap<String, Strategy>,
}

impl StrategyStore {
    pub fn new() -> Self {
        Self {
            strategies: HashMap::new(),
        }
    }
    
    pub fn add(&mut self, strategy: Strategy) -> Result<(), String> {
        if self.strategies.contains_key(&strategy.name) {
            return Err(format!("Strategy '{}' already exists", strategy.name));
        }
        self.strategies.insert(strategy.name.clone(), strategy);
        Ok(())
    }
    
    pub fn get(&self, name: &str) -> Option<&Strategy> {
        self.strategies.get(name)
    }
    
    pub fn remove(&mut self, name: &str) -> Option<Strategy> {
        self.strategies.remove(name)
    }
    
    pub fn list(&self) -> Vec<Strategy> {
        self.strategies.values().cloned().collect()
    }
}