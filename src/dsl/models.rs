use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use serde_json::Value;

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
    Price(PriceOp),
    Candles(CandlesOp),
    Balance(BalanceOp),
    Trades(TradesOp),
    Orders(OrdersOp),
    Buy(BuyOp),
    Sell(SellOp),
    #[serde(rename = "limit_buy")]
    LimitBuy(LimitBuyOp),
    #[serde(rename = "limit_sell")]
    LimitSell(LimitSellOp),
    #[serde(rename = "cancel_all_orders")]
    CancelAllOrders(CancelAllOrdersOp),
    First(FirstOp),
    Last(LastOp),
    Field(FieldOp),
    Aggregate(AggregateOp),
    Compute(ComputeOp),
    If(IfStep),
    Filter(FilterOp),
    #[serde(rename = "is_empty")]
    IsEmpty(IsEmptyOp),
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
    pub path: Vec<String>,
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
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub pair: String,
    pub save_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CandlesOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub pair: String,
    pub interval: String,
    pub since: Option<String>,
    pub save_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BalanceOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub asset: String,
    pub save_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradesOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub save_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrdersOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub save_as: String,
}

// ============================================================================
// Amount Type (for both token and USD amounts)
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Amount {
    Number(f64),
    Variable(String),
}

impl Amount {
    pub fn resolve(&self, get_var: impl Fn(&str) -> Result<&Value, anyhow::Error>) -> anyhow::Result<f64> {
        match self {
            Amount::Number(n) => Ok(*n),
            Amount::Variable(var) => {
                let var_name = var.strip_prefix('$').ok_or_else(|| {
                    anyhow::anyhow!("Variable reference must start with '$': {}", var)
                })?;
                let val = get_var(var_name)?;
                val.as_f64().ok_or_else(|| {
                    anyhow::anyhow!("Variable '{}' must be a number, got {:?}", var_name, val)
                })
            }
        }
    }
}

// ============================================================================
//  Actions
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BuyOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub pair: String,
    pub amount_usd: Amount,  // Changed to Amount to support variables
    pub condition: Option<String>,
    pub save_output_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SellOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub pair: String,
    pub amount: SellAmount,
    pub condition: Option<String>,
    pub save_output_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SellAmount {
    All(String),
    Number(f64),
    Variable(String),
}

impl SellAmount {
    pub fn resolve(&self, get_var: impl Fn(&str) -> Result<&Value, anyhow::Error>) -> anyhow::Result<Option<f64>> {
        match self {
            SellAmount::All(_s) => Ok(None), // "all" means sell everything
            SellAmount::Number(n) => Ok(Some(*n)),
            SellAmount::Variable(var) => {
                let var_name = var.strip_prefix('$').ok_or_else(|| {
                    anyhow::anyhow!("Variable reference must start with '$': {}", var)
                })?;
                let val = get_var(var_name)?;
                Ok(Some(val.as_f64().ok_or_else(|| {
                    anyhow::anyhow!("Variable '{}' must be a number, got {:?}", var_name, val)
                })?))
            }
        }
    }
    
    pub fn is_all(&self) -> bool {
        matches!(self, SellAmount::All(_))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LimitBuyOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub pair: String,
    pub amount: Option<Amount>,      // token volume
    pub amount_usd: Option<Amount>,  // USD amount
    pub price: String,
    pub condition: Option<String>,
    pub save_output_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LimitSellOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub pair: String,
    pub amount: Option<Amount>,      // token volume
    pub amount_usd: Option<Amount>,  // USD amount
    pub price: String,
    pub condition: Option<String>,
    pub save_output_as: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelAllOrdersOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub pair: String,
    pub condition: Option<String>,
    pub save_output_as: String,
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
    Not(NotCondition),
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
pub struct NotCondition {
    pub condition: Box<Condition>,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IsEmptyOp {
    pub id: Option<String>,
    pub description: Option<String>,
    pub source: String,
    pub save_as: String,
}

// ============================================================================
// Action Types 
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