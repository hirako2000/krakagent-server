use super::models::*;
use crate::dsl::normalizer::{normalize_ohlc_response, normalize_ticker_response};
use crate::dsl::time_parser::{parse_interval_to_minutes, parse_since_to_timestamp};
use anyhow::{Result, anyhow};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::process::Command;
use std::sync::Arc;
use tokio::sync::broadcast;

pub struct Executor {
    vars: HashMap<String, Value>,
    broadcaster: Option<Arc<broadcast::Sender<String>>>,
}

impl Executor {
    pub fn new() -> Self {
        Self {
            vars: HashMap::new(),
            broadcaster: None,
        }
    }

    pub fn with_broadcaster(tx: Arc<broadcast::Sender<String>>) -> Self {
        Self {
            vars: HashMap::new(),
            broadcaster: Some(tx),
        }
    }

    fn broadcast(&self, event: &Value) {
        if let Some(tx) = &self.broadcaster {
            if let Ok(json) = serde_json::to_string(event) {
                let _ = tx.send(json);
            }
        }
    }

    pub fn execute_strategy(&mut self, strategy: &Strategy) -> Result<()> {
        let start_time = std::time::Instant::now();
        let total_steps = strategy.steps.len();

        self.broadcast(&json!({
            "type": "strategy_start",
            "strategy": strategy.name,
            "description": strategy.description,
            "schedule": strategy.schedule,
            "timestamp": chrono::Utc::now().to_rfc3339()
        }));

        log::info!("=== Starting Strategy: {} ===", strategy.name);
        log::info!("Description: {}", strategy.description);
        log::info!("Schedule: {}", strategy.schedule);
        log::info!("Total steps: {}", total_steps);
        self.vars.clear();

        for (i, step) in strategy.steps.iter().enumerate() {
            let step_start = std::time::Instant::now();
            let step_desc = self.get_step_description(step);
            let step_index = i + 1;
            let step_type = self.get_step_type(step);

            self.broadcast(&json!({
                "type": "step_start",
                "step_type": step_type,
                "strategy": strategy.name,
                "step_index": step_index,
                "total_steps": total_steps,
                "description": step_desc,
                "timestamp": chrono::Utc::now().to_rfc3339(),
                "step": step
            }));

            log::info!("--- Step {}/{}: {} ---", step_index, total_steps, step_desc);

            let result = self.execute_step(step);
            let duration = step_start.elapsed().as_millis();

            match result {
                Ok(Some(executed)) => {
                    let outcome = if executed { "success" } else { "skipped" };

                    let result_value = if let Some(var_name) = Self::get_output_variable(step) {
                        self.vars.get(var_name).cloned()
                    } else {
                        None
                    };
                    self.broadcast(&json!({
                        "type": "step_complete",
                        "outcome": outcome,
                        "step_type": step_type,
                        "strategy": strategy.name,
                        "step_index": step_index,
                        "total_steps": total_steps,
                        "description": step_desc,
                        "status": "success",
                        "duration_ms": duration,
                        "timestamp": chrono::Utc::now().to_rfc3339(),
                        "step": step,
                        "result": result_value
                    }));
                    if executed {
                        log::info!("✅ Step executed successfully");
                    } else {
                        log::info!("⏭️ Step skipped");
                    }
                }
                Ok(None) => {
                    self.broadcast(&json!({
                        "type": "step_complete",
                        "outcome": "success",
                        "step_type": step_type,
                        "strategy": strategy.name,
                        "step_index": step_index,
                        "total_steps": total_steps,
                        "description": step_desc,
                        "status": "success",
                        "duration_ms": duration,
                        "timestamp": chrono::Utc::now().to_rfc3339(),
                        "step": step
                    }));
                }
                Err(e) => {
                    self.broadcast(&json!({
                        "type": "step_complete",
                        "outcome": "error",
                        "step_type": step_type,
                        "strategy": strategy.name,
                        "step_index": step_index,
                        "total_steps": total_steps,
                        "description": step_desc,
                        "status": "error",
                        "error": e.to_string(),
                        "duration_ms": duration,
                        "timestamp": chrono::Utc::now().to_rfc3339(),
                        "step": step
                    }));
                    log::error!("❌ Step failed: {}", e);
                    return Err(e);
                }
            }
        }

        self.broadcast(&json!({
            "type": "strategy_complete",
            "strategy": strategy.name,
            "status": "success",
            "total_duration_ms": start_time.elapsed().as_millis(),
            "timestamp": chrono::Utc::now().to_rfc3339()
        }));

        log::info!(
            "=== Strategy '{}' completed successfully ===",
            strategy.name
        );
        Ok(())
    }

    fn get_output_variable(step: &Step) -> Option<&str> {
        match step {
            Step::If(if_step) => Some(&if_step.save_output_as),
            Step::Price(op) => Some(&op.save_as),
            Step::Balance(op) => Some(&op.save_as),
            Step::Candles(op) => Some(&op.save_as),
            Step::Trades(op) => Some(&op.save_as),
            Step::Orders(op) => Some(&op.save_as),
            Step::Buy(op) => Some(&op.save_output_as),
            Step::Sell(op) => Some(&op.save_output_as),
            Step::LimitBuy(op) => Some(&op.save_output_as),
            Step::LimitSell(op) => Some(&op.save_output_as),
            Step::CancelAllOrders(op) => Some(&op.save_output_as),
            Step::First(op) => Some(&op.save_as),
            Step::Last(op) => Some(&op.save_as),
            Step::Field(op) => Some(&op.save_as),
            Step::Aggregate(op) => Some(&op.save_as),
            Step::Compute(op) => Some(&op.save_as),
            Step::Filter(op) => Some(&op.save_as),
            Step::IsEmpty(op) => Some(&op.save_as),
            _ => None,
        }
    }

    fn get_step_description(&self, step: &Step) -> String {
        match step {
            Step::Command(cmd) => cmd
                .description
                .clone()
                .unwrap_or_else(|| format!("Execute command: {:?}", cmd.command)),
            Step::Price(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Get price for {}", op.pair)),
            Step::Candles(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Get candles for {}", op.pair)),
            Step::Balance(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Get balance for {}", op.asset)),
            Step::Trades(op) => op
                .description
                .clone()
                .unwrap_or_else(|| "Get trade history".to_string()),
            Step::Orders(op) => op
                .description
                .clone()
                .unwrap_or_else(|| "Get open orders".to_string()),
            Step::Buy(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Buy operation for {}", op.pair)), // Fixed line
            Step::Sell(op) => op.description.clone().unwrap_or_else(|| "Sell".to_string()),
            Step::LimitBuy(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Limit buy {} at price", op.pair)),
            Step::LimitSell(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Limit sell {} at price", op.pair)),
            Step::CancelAllOrders(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Cancel all orders for {}", op.pair)),
            Step::IsEmpty(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Check if '{}' is empty", op.source)),
            Step::First(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Get first element from '{}'", op.source)),
            Step::Last(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Get last element from '{}'", op.source)),
            Step::Field(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Extract field from '{}'", op.source)),
            Step::Aggregate(op) => op
                .description
                .clone()
                .unwrap_or_else(|| format!("Compute {} of field '{}'", op.agg, op.field)),
            Step::Compute(op) => op.description.clone().unwrap_or_else(|| {
                format!(
                    "Compute: {} {} {:?}",
                    op.source, op.modifier.op, op.modifier.value
                )
            }),
            Step::If(if_step) => if_step.description.clone().unwrap_or_else(|| {
                format!("Check condition and save to '{}'", if_step.save_output_as)
            }),
            Step::Filter(op) => op.description.clone().unwrap_or_else(|| {
                format!(
                    "Filter array from '{}' where {} {} {:?}",
                    op.source, op.condition.field, op.condition.op, op.condition.value
                )
            }),
        }
    }

    fn get_step_type(&self, step: &Step) -> String {
        match step {
            Step::Command(_) => "command".to_string(),
            Step::Price(_) => "price".to_string(),
            Step::Candles(_) => "candles".to_string(),
            Step::Balance(_) => "balance".to_string(),
            Step::Trades(_) => "trades".to_string(),
            Step::Orders(_) => "orders".to_string(),
            Step::Buy(_) => "buy".to_string(),
            Step::Sell(_) => "sell".to_string(),
            Step::LimitBuy(_) => "limit_buy".to_string(),
            Step::LimitSell(_) => "limit_sell".to_string(),
            Step::CancelAllOrders(_) => "cancel_all_orders".to_string(),
            Step::IsEmpty(_) => "is_empty".to_string(),
            Step::First(_) => "first".to_string(),
            Step::Last(_) => "last".to_string(),
            Step::Field(_) => "field".to_string(),
            Step::Aggregate(_) => "aggregate".to_string(),
            Step::Compute(_) => "compute".to_string(),
            Step::If(_) => "if".to_string(),
            Step::Filter(_) => "filter".to_string(),
        }
    }

    fn execute_step(&mut self, step: &Step) -> Result<Option<bool>> {
        match step {
            Step::Command(cmd) => {
                let executed = self.execute_command(cmd)?;
                Ok(Some(executed))
            }
            Step::Price(op) => {
                self.execute_price(op)?;
                Ok(Some(true))
            }
            Step::Candles(op) => {
                self.execute_candles(op)?;
                Ok(Some(true))
            }
            Step::Balance(op) => {
                self.execute_balance(op)?;
                Ok(Some(true))
            }
            Step::Trades(op) => {
                self.execute_trades(op)?;
                Ok(Some(true))
            }
            Step::Orders(op) => {
                self.execute_orders(op)?;
                Ok(Some(true))
            }
            Step::Buy(op) => {
                let should_execute = if let Some(ref cond) = op.condition {
                    let cond_value = self.get_var(cond)?;
                    cond_value.as_bool().unwrap_or(false)
                } else {
                    true
                };

                if !should_execute {
                    log::info!("⏭️ Skipping buy (condition false)");
                    return Ok(Some(false));
                }

                self.execute_buy(op)?;
                Ok(Some(true))
            }
            Step::Sell(op) => {
                let should_execute = if let Some(ref cond) = op.condition {
                    let cond_value = self.get_var(cond)?;
                    cond_value.as_bool().unwrap_or(false)
                } else {
                    true
                };

                if !should_execute {
                    log::info!("⏭️ Skipping sell (condition false)");
                    return Ok(Some(false));
                }

                self.execute_sell(op)?;
                Ok(Some(true))
            }
            Step::LimitBuy(op) => {
                let should_execute = if let Some(ref cond) = op.condition {
                    let cond_value = self.get_var(cond)?;
                    cond_value.as_bool().unwrap_or(false)
                } else {
                    true
                };

                if !should_execute {
                    log::info!("⏭️ Skipping limit buy (condition false)");
                    return Ok(Some(false));
                }

                self.execute_limit_buy(op)?;
                Ok(Some(true))
            }
            Step::LimitSell(op) => {
                let should_execute = if let Some(ref cond) = op.condition {
                    let cond_value = self.get_var(cond)?;
                    cond_value.as_bool().unwrap_or(false)
                } else {
                    true
                };

                if !should_execute {
                    log::info!("⏭️ Skipping limit sell (condition false)");
                    return Ok(Some(false));
                }

                self.execute_limit_sell(op)?;
                Ok(Some(true))
            }
            Step::CancelAllOrders(op) => {
                let should_execute = if let Some(ref cond) = op.condition {
                    let cond_value = self.get_var(cond)?;
                    cond_value.as_bool().unwrap_or(false)
                } else {
                    true
                };

                if !should_execute {
                    log::info!("⏭️ Skipping cancel all orders (condition false)");
                    return Ok(Some(false));
                }

                self.execute_cancel_all_orders(op)?;
                Ok(Some(true))
            }
            Step::First(op) => {
                self.execute_first(op)?;
                Ok(Some(true))
            }
            Step::Last(op) => {
                self.execute_last(op)?;
                Ok(Some(true))
            }
            Step::Field(op) => {
                self.execute_field(op)?;
                Ok(Some(true))
            }
            Step::Aggregate(op) => {
                self.execute_aggregate(op)?;
                Ok(Some(true))
            }
            Step::Compute(op) => {
                self.execute_compute(op)?;
                Ok(Some(true))
            }
            Step::If(if_step) => {
                self.execute_if(if_step)?;
                Ok(Some(true))
            }
            Step::Filter(op) => {
                self.execute_filter(op)?;
                Ok(Some(true))
            }
            Step::IsEmpty(op) => {
                self.execute_is_empty(op)?;
                Ok(Some(true))
            }
        }
    }

    fn execute_command(&mut self, cmd: &CommandStep) -> Result<bool> {
        if let Some(condition_var) = &cmd.condition {
            let condition_value = self.get_var(condition_var)?;
            let should_execute = condition_value.as_bool().unwrap_or(false);

            if !should_execute {
                log::info!(
                    "⏭️ Skipping command '{}' (condition '{}' is false)",
                    cmd.description.as_deref().unwrap_or("unknown"),
                    condition_var
                );
                return Ok(false);
            }
            log::info!(
                "✅ Condition '{}' is true, executing command",
                condition_var
            );
        }

        let expanded_args = self.expand_args(&cmd.command)?;
        let processed_args = self.process_time_args(&expanded_args)?;
        let final_args = self.ensure_json_output(&processed_args);

        log::info!("📝 Executing CLI command: {:?}", final_args);

        if final_args.is_empty() {
            return Err(anyhow!("Empty command in step {:?}", cmd.id));
        }

        match self.run_cli(&final_args) {
            Ok(output) => {
                let normalized = self.normalize_response(output, &final_args);

                log::info!("✅ Command succeeded");
                log::info!("📤 Output saved to variable: '{}'", cmd.save_output_as);

                self.vars.insert(cmd.save_output_as.clone(), normalized);
                Ok(true)
            }
            Err(e) => {
                log::error!("❌ Command failed: {}", e);
                Err(e)
            }
        }
    }

    fn ensure_json_output(&self, args: &[String]) -> Vec<String> {
        let mut result = args.to_vec();

        if result.is_empty() || result[0] != "kraken" {
            return result;
        }

        let has_output_flag = result.iter().any(|arg| arg == "-o" || arg == "--output");

        let is_text_only = result.iter().any(|arg| {
            arg == "help"
                || arg == "--help"
                || arg == "-h"
                || arg == "version"
                || arg == "--version"
        });

        if !has_output_flag && !is_text_only {
            result.push("-o".to_string());
            result.push("json".to_string());
        }

        result
    }

    fn process_time_args(&self, args: &[String]) -> Result<Vec<String>> {
        let mut processed = Vec::new();
        let mut i = 0;

        while i < args.len() {
            let arg = &args[i];

            if arg == "--interval" && i + 1 < args.len() {
                let interval_value = &args[i + 1];
                let parsed = parse_interval_to_minutes(interval_value)?;
                processed.push(arg.clone());
                processed.push(parsed.to_string());
                i += 2;
                continue;
            }

            if arg == "--since" && i + 1 < args.len() {
                let since_value = &args[i + 1];
                let parsed = parse_since_to_timestamp(since_value)?;
                processed.push(arg.clone());
                processed.push(parsed.to_string());
                i += 2;
                continue;
            }

            processed.push(arg.clone());
            i += 1;
        }

        Ok(processed)
    }

    fn normalize_response(&self, output: Value, command: &[String]) -> Value {
        if command.len() < 2 {
            return output;
        }

        match command[1].as_str() {
            "ticker" => {
                if command.len() >= 3 {
                    normalize_ticker_response(output, &command[2])
                } else {
                    output
                }
            }
            "ohlc" => {
                if command.len() >= 3 {
                    let pair = &command[2];
                    let interval = self.extract_interval_from_command(command).unwrap_or(60);
                    match normalize_ohlc_response(output, pair, interval) {
                        Ok(normalized) => normalized,
                        Err(e) => {
                            log::error!("Failed to normalize OHLC response: {}", e);
                            json!({ "error": e.to_string() })
                        }
                    }
                } else {
                    output
                }
            }
            _ => output,
        }
    }

    fn extract_interval_from_command(&self, command: &[String]) -> Option<u64> {
        for i in 0..command.len().saturating_sub(1) {
            if command[i] == "--interval" {
                if let Ok(parsed) = parse_interval_to_minutes(&command[i + 1]) {
                    return Some(parsed);
                }
            }
        }
        None
    }

    fn run_cli(&self, args: &[String]) -> Result<Value> {
        log::debug!("🚀 Running: {} {}", args[0], args[1..].join(" "));

        let output = Command::new(&args[0])
            .args(&args[1..])
            .output()
            .map_err(|e| anyhow!("Failed to execute command {:?}: {}", args, e))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            log::error!("❌ CLI stderr: {}", stderr);
            return Err(anyhow!(
                "CLI execution failed with exit code {:?}: {}",
                output.status.code(),
                stderr
            ));
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        log::debug!("📄 Raw stdout: {}", stdout);

        let json: Value = serde_json::from_str(&stdout)
            .map_err(|e| anyhow!("Failed to parse JSON output: {}\nOutput was: {}", e, stdout))?;

        Ok(json)
    }

    fn execute_price(&mut self, op: &PriceOp) -> Result<()> {
        log::info!("💰 Getting price for {}", op.pair);

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async { crate::cli::kraken::get_ticker(&op.pair, Some("json")).await })
        })?;

        let normalized = normalize_ticker_response(result, &op.pair);
        let price = normalized
            .get("price")
            .ok_or_else(|| anyhow!("Failed to extract price from ticker response"))?;

        log::info!("✅ Price: {}", price);
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(op.save_as.clone(), price.clone());
        Ok(())
    }

    fn execute_candles(&mut self, op: &CandlesOp) -> Result<()> {
        log::info!(
            "📊 Fetching candles for {} interval {}",
            op.pair,
            op.interval
        );

        let interval_minutes = parse_interval_to_minutes(&op.interval)?;

        let since_timestamp = if let Some(since) = &op.since {
            if since.starts_with('-') {
                let timestamp = parse_since_to_timestamp(since)?;
                timestamp.to_string()
            } else {
                since.clone()
            }
        } else {
            let default_timestamp = (chrono::Utc::now() - chrono::Duration::hours(1)).timestamp();
            default_timestamp.to_string()
        };

        log::info!("📊 Since timestamp: {}", since_timestamp);

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                crate::cli::kraken::get_ohlc(
                    &op.pair,
                    interval_minutes,
                    &since_timestamp,
                    Some("json"),
                )
                .await
            })
        })?;

        let normalized = normalize_ohlc_response(result, &op.pair, interval_minutes)?;

        log::info!("✅ Candles saved as: '{}'", op.save_as);

        self.vars.insert(op.save_as.clone(), normalized);
        Ok(())
    }

    fn execute_balance(&mut self, op: &BalanceOp) -> Result<()> {
        log::info!("💰 Getting balance for {}", op.asset);

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async { crate::cli::kraken::get_balance(Some("json")).await })
        })?;

        let balance = result
            .get("balances")
            .and_then(|b| b.get(&op.asset))
            .and_then(|asset| asset.get("available"))
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);

        log::info!("✅ Balance for {}: {}", op.asset, balance);
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(op.save_as.clone(), json!(balance));
        Ok(())
    }

    fn execute_trades(&mut self, op: &TradesOp) -> Result<()> {
        log::info!("📜 Fetching trade history");

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async { crate::cli::kraken::get_paper_history(Some("json")).await })
        })?;

        let trades = result.get("trades").cloned().unwrap_or(json!([]));

        log::info!("✅ Trades saved as: '{}'", op.save_as);

        self.vars.insert(op.save_as.clone(), trades);
        Ok(())
    }

    fn execute_orders(&mut self, op: &OrdersOp) -> Result<()> {
        log::info!("📋 Fetching open orders");

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async { crate::cli::kraken::get_paper_orders(Some("json")).await })
        })?;

        let orders = result.get("open_orders").cloned().unwrap_or(json!([]));

        log::info!("✅ Orders saved as: '{}'", op.save_as);

        self.vars.insert(op.save_as.clone(), orders);
        Ok(())
    }

    fn resolve_amount(&self, amount: &Amount) -> Result<f64> {
        match amount {
            Amount::Number(n) => Ok(*n),
            Amount::Variable(var) => {
                let var_name = var.strip_prefix('$').ok_or_else(|| {
                    anyhow::anyhow!("Variable reference must start with '$': {}", var)
                })?;
                let val = self.get_var(var_name)?;
                val.as_f64().ok_or_else(|| {
                    anyhow::anyhow!("Variable '{}' must be a number, got {:?}", var_name, val)
                })
            }
        }
    }

    fn resolve_sell_amount(&self, amount: &SellAmount) -> Result<Option<f64>> {
        match amount {
            SellAmount::All(_) => Ok(None),
            SellAmount::Number(n) => Ok(Some(*n)),
            SellAmount::Variable(var) => {
                let var_name = var.strip_prefix('$').ok_or_else(|| {
                    anyhow::anyhow!("Variable reference must start with '$': {}", var)
                })?;
                let val = self.get_var(var_name)?;
                Ok(Some(val.as_f64().ok_or_else(|| {
                    anyhow::anyhow!("Variable '{}' must be a number, got {:?}", var_name, val)
                })?))
            }
        }
    }

    fn execute_buy(&mut self, op: &BuyOp) -> Result<bool> {
        let amount_usd = self.resolve_amount(&op.amount_usd)?;

        log::info!("🟢 Buying {} USD of {}", amount_usd, op.pair);

        let price_result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async { crate::cli::kraken::get_ticker(&op.pair, Some("json")).await })
        })?;

        let normalized = normalize_ticker_response(price_result, &op.pair);
        let price: f64 = normalized
            .get("price")
            .and_then(|p| p.as_f64())
            .unwrap_or(0.0);

        if price <= 0.0 {
            return Err(anyhow!("Failed to get valid price for {}", op.pair));
        }

        let volume = amount_usd / price;

        log::info!("📊 Current price: {}, Volume: {}", price, volume);

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                crate::cli::kraken::place_paper_order(
                    "buy",
                    &op.pair,
                    volume,
                    "market",
                    None,
                    Some("json"),
                )
                .await
            })
        })?;

        self.vars.insert(op.save_output_as.clone(), result);
        Ok(true)
    }

    fn execute_sell(&mut self, op: &SellOp) -> Result<bool> {
        let asset = op.pair.trim_end_matches("USD").to_string();

        let volume = match self.resolve_sell_amount(&op.amount)? {
            Some(amount) => amount,
            None => {
                let balance_result = tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current()
                        .block_on(async { crate::cli::kraken::get_balance(Some("json")).await })
                })?;

                balance_result
                    .get("balances")
                    .and_then(|b| b.get(&asset))
                    .and_then(|asset_data| asset_data.get("total"))
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0)
            }
        };

        if volume <= 0.0 {
            log::info!("⏭️ No position to sell, skipping");
            return Ok(false);
        }

        log::info!("🔴 Selling {} of {}", volume, op.pair);

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                crate::cli::kraken::place_paper_order(
                    "sell",
                    &op.pair,
                    volume,
                    "market",
                    None,
                    Some("json"),
                )
                .await
            })
        })?;

        self.vars.insert(op.save_output_as.clone(), result);
        Ok(true)
    }

    fn execute_limit_buy(&mut self, op: &LimitBuyOp) -> Result<bool> {
        let price_str = self.expand_string(&op.price)?;
        let price = price_str.parse::<f64>()?;

        let volume = if let Some(amount_usd) = &op.amount_usd {
            let usd_amount = self.resolve_amount(amount_usd)?;
            usd_amount / price
        } else if let Some(amount) = &op.amount {
            self.resolve_amount(amount)?
        } else {
            return Err(anyhow!(
                "Either amount or amount_usd must be specified for limit buy"
            ));
        };

        log::info!("🟢 Placing limit buy: {} {} at {}", volume, op.pair, price);

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                crate::cli::kraken::place_paper_order(
                    "buy",
                    &op.pair,
                    volume,
                    "limit",
                    Some(price),
                    Some("json"),
                )
                .await
            })
        })?;

        self.vars.insert(op.save_output_as.clone(), result);
        Ok(true)
    }

    fn execute_limit_sell(&mut self, op: &LimitSellOp) -> Result<bool> {
        let price_str = self.expand_string(&op.price)?;
        let price = price_str.parse::<f64>()?;

        let volume = if let Some(amount_usd) = &op.amount_usd {
            let usd_amount = self.resolve_amount(amount_usd)?;
            usd_amount / price
        } else if let Some(amount) = &op.amount {
            self.resolve_amount(amount)?
        } else {
            return Err(anyhow!(
                "Either amount or amount_usd must be specified for limit sell"
            ));
        };

        log::info!("🔴 Placing limit sell: {} {} at {}", volume, op.pair, price);

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                crate::cli::kraken::place_paper_order(
                    "sell",
                    &op.pair,
                    volume,
                    "limit",
                    Some(price),
                    Some("json"),
                )
                .await
            })
        })?;

        self.vars.insert(op.save_output_as.clone(), result);
        Ok(true)
    }

    fn execute_cancel_all_orders(&mut self, op: &CancelAllOrdersOp) -> Result<bool> {
        log::info!("❌ Cancelling all orders for {}", op.pair);

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(async { crate::cli::kraken::cancel_all_paper_orders(Some("json")).await })
        })?;

        self.vars.insert(op.save_output_as.clone(), result);
        Ok(true)
    }

    fn expand_string(&self, s: &str) -> Result<String> {
        if s.starts_with('$') {
            let var_name = &s[1..];
            let val = self.get_var(var_name)?;
            Ok(match val {
                Value::Number(n) => n.to_string(),
                Value::String(s) => s.clone(),
                _ => val.to_string(),
            })
        } else {
            Ok(s.to_string())
        }
    }

    fn execute_first(&mut self, op: &FirstOp) -> Result<()> {
        log::info!("🔍 Getting first element from array '{}'", op.source);

        let source = self.get_var(&op.source)?;
        let array = source
            .as_array()
            .ok_or_else(|| anyhow!("Source '{}' is not an array", op.source))?;

        if array.is_empty() {
            log::info!("⚠️ Array '{}' is empty, saving null", op.source);
            self.vars.insert(op.save_as.clone(), Value::Null);
            return Ok(());
        }

        let first = array.first().unwrap();
        log::info!("✅ First element: {}", first);
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(op.save_as.clone(), first.clone());
        Ok(())
    }

    fn execute_last(&mut self, op: &LastOp) -> Result<()> {
        log::info!("🔍 Getting last element from array '{}'", op.source);

        let source = self.get_var(&op.source)?;
        let array = source
            .as_array()
            .ok_or_else(|| anyhow!("Source '{}' is not an array", op.source))?;

        if array.is_empty() {
            log::info!("⚠️ Array '{}' is empty, saving null", op.source);
            self.vars.insert(op.save_as.clone(), Value::Null);
            return Ok(());
        }

        let last = array.last().unwrap();
        log::info!("✅ Last element: {}", last);
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(op.save_as.clone(), last.clone());
        Ok(())
    }

    fn execute_field(&mut self, op: &FieldOp) -> Result<()> {
        let source = self.get_var(&op.source)?;
        let mut current = source;

        for key in &op.path {
            // can be field/object
            if let Some(obj) = current.as_object() {
                current = obj
                    .get(key)
                    .ok_or_else(|| anyhow!("Path segment '{}' not found in '{}'", key, op.source))?;
            } 
            // or array, index if key parses to usize
            else if let Some(arr) = current.as_array() {
                let idx = key.parse::<usize>()
                    .map_err(|_| anyhow!("Cannot index array with non-numeric key '{}'", key))?;
                current = arr.get(idx)
                    .ok_or_else(|| anyhow!("Array index {} out of bounds", idx))?;
            }
            else {
                return Err(anyhow!("Cannot navigate into {:?} with key '{}'", current, key));
            }
        }

        self.vars.insert(op.save_as.clone(), current.clone());
        Ok(())
    }

    fn execute_aggregate(&mut self, op: &AggregateOp) -> Result<()> {
        log::info!(
            "📊 Computing {} of field '{}' from array '{}'",
            op.agg,
            op.field,
            op.source
        );

        let source = self.get_var(&op.source)?;
        let mut current = source;

        let array_path = if op.path.is_empty() && op.source == "candles" {
            vec!["all".to_string()]
        } else {
            op.path.clone()
        };

        for key in &array_path {
            current = current
                .get(key)
                .ok_or_else(|| anyhow!("Path segment '{}' not found in '{}'", key, op.source))?;
        }

        let array = current.as_array().ok_or_else(|| {
            anyhow!(
                "Source '{}' is not an array after path {:?}",
                op.source,
                array_path
            )
        })?;

        let values: Vec<f64> = array
            .iter()
            .filter_map(|item| item.get(&op.field))
            .filter_map(|v| v.as_f64())
            .collect();

        if values.is_empty() {
            return Err(anyhow!(
                "No valid numbers found in array for field '{}'",
                op.field
            ));
        }

        let result = match op.agg.as_str() {
            "sum" => values.iter().sum(),
            "avg" => values.iter().sum::<f64>() / values.len() as f64,
            "max" => values.iter().fold(f64::NEG_INFINITY, |a, &b| a.max(b)),
            "min" => values.iter().fold(f64::INFINITY, |a, &b| a.min(b)),
            _ => return Err(anyhow!("Unknown aggregation rule '{}'", op.agg)),
        };

        log::info!("✅ Result: {}", result);
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(
            op.save_as.clone(),
            Value::Number(
                serde_json::Number::from_f64(result).unwrap_or(serde_json::Number::from(0)),
            ),
        );
        Ok(())
    }

    fn execute_compute(&mut self, op: &ComputeOp) -> Result<()> {
        log::info!(
            "🧮 Computing: {} {} {:?}",
            op.source,
            op.modifier.op,
            op.modifier.value
        );

        let source = self.resolve_number(&op.source)?;

        let modifier_value = match &op.modifier.value {
            ModifierValue::Number(num) => *num,
            ModifierValue::Variable(var) => {
                let var_name = var
                    .strip_prefix('$')
                    .ok_or_else(|| anyhow!("Variable reference must start with '$': {}", var))?;
                self.resolve_number(var_name)?
            }
        };

        let result = match op.modifier.op.as_str() {
            "*" => source * modifier_value,
            "/" => source / modifier_value,
            "+" => source + modifier_value,
            "-" => source - modifier_value,
            _ => return Err(anyhow!("Unknown computation operator '{}'", op.modifier.op)),
        };

        log::info!(
            "✅ Result: {} {} {} = {}",
            source,
            op.modifier.op,
            modifier_value,
            result
        );
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(
            op.save_as.clone(),
            Value::Number(
                serde_json::Number::from_f64(result).unwrap_or(serde_json::Number::from(0)),
            ),
        );
        Ok(())
    }

    fn execute_if(&mut self, if_step: &IfStep) -> Result<()> {
        log::info!("⚖️ Evaluating condition for '{}'", if_step.save_output_as);

        let condition_result = self.evaluate_condition(&if_step.condition)?;

        self.vars.insert(
            if_step.save_output_as.clone(),
            Value::Bool(condition_result),
        );

        log::info!(
            "📤 Saved condition result to variable: '{}' = {}",
            if_step.save_output_as,
            condition_result
        );

        Ok(())
    }

    fn execute_filter(&mut self, op: &FilterOp) -> Result<()> {
        log::info!(
            "🔍 Filtering array from '{}' with condition {:?}",
            op.source,
            op.condition
        );

        let source = self.get_var(&op.source)?;
        let mut current = source;

        for key in &op.path {
            current = current
                .get(key)
                .ok_or_else(|| anyhow!("Path segment '{}' not found in '{}'", key, op.source))?;
        }

        let array = current
            .as_array()
            .ok_or_else(|| anyhow!("Source '{}' is not an array", op.source))?;

        let filter_value = match &op.condition.value {
            FilterValue::String(s) => Value::String(s.clone()),
            FilterValue::Number(n) => Value::Number(
                serde_json::Number::from_f64(*n).unwrap_or(serde_json::Number::from(0)),
            ),
            FilterValue::Bool(b) => Value::Bool(*b),
        };

        let filtered: Vec<Value> = array
            .iter()
            .filter(|item| {
                let field_value = match item.get(&op.condition.field) {
                    Some(v) => v,
                    None => return false,
                };

                match op.condition.op.as_str() {
                    "==" => field_value == &filter_value,
                    "!=" => field_value != &filter_value,
                    ">" => match (field_value.as_f64(), filter_value.as_f64()) {
                        (Some(a), Some(b)) => a > b,
                        _ => false,
                    },
                    "<" => match (field_value.as_f64(), filter_value.as_f64()) {
                        (Some(a), Some(b)) => a < b,
                        _ => false,
                    },
                    ">=" => match (field_value.as_f64(), filter_value.as_f64()) {
                        (Some(a), Some(b)) => a >= b,
                        _ => false,
                    },
                    "<=" => match (field_value.as_f64(), filter_value.as_f64()) {
                        (Some(a), Some(b)) => a <= b,
                        _ => false,
                    },
                    _ => false,
                }
            })
            .cloned()
            .collect();

        log::info!(
            "✅ Filtered {} items to {} items",
            array.len(),
            filtered.len()
        );
        log::info!("📤 Saved as: '{}'", op.save_as);

        self.vars.insert(op.save_as.clone(), Value::Array(filtered));
        Ok(())
    }

    fn evaluate_condition(&mut self, cond: &Condition) -> Result<bool> {
        match cond {
            Condition::Binary(binary) => self.evaluate_binary(binary),
            Condition::And(and) => {
                for c in &and.conditions {
                    if !self.evaluate_condition(c)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Condition::Or(or) => {
                for c in &or.conditions {
                    if self.evaluate_condition(c)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Condition::Not(not) => Ok(!self.evaluate_condition(&not.condition)?),
            Condition::Variable(var) => {
                let value = self.get_var(var)?;
                value
                    .as_bool()
                    .ok_or_else(|| anyhow!("Variable '{}' is not a boolean", var))
            }
        }
    }

    fn execute_is_empty(&mut self, op: &IsEmptyOp) -> Result<()> {
        let source = self.get_var(&op.source)?;
        let is_empty = match source {
            Value::Array(arr) => arr.is_empty(),
            Value::Null => true,
            _ => false,
        };
        log::info!("✅ Array '{}' is empty: {}", op.source, is_empty);
        log::info!("📤 Saved as: '{}'", op.save_as);
        self.vars.insert(op.save_as.clone(), Value::Bool(is_empty));
        Ok(())
    }

    fn evaluate_binary(&mut self, binary: &BinaryCondition) -> Result<bool> {
        let left = self.get_var(&binary.left)?;
        let right_value = match &binary.right {
            RightValue::Variable(var) => {
                let var_name = var.strip_prefix('$').ok_or_else(|| {
                    anyhow!(
                        "Variable references in conditions must use '$' prefix: {}",
                        var
                    )
                })?;
                self.get_var(var_name)?
            }
            RightValue::Number(num) => &Value::Number(
                serde_json::Number::from_f64(*num).unwrap_or(serde_json::Number::from(0)),
            ),
        };

        match (left, right_value) {
            (Value::Null, Value::Null) => {
                return Ok(match binary.op.as_str() {
                    "==" => true,
                    "!=" => false,
                    _ => false,
                });
            }
            (Value::Null, _) => {
                return Ok(match binary.op.as_str() {
                    "==" => false,
                    "!=" => true,
                    _ => false,
                });
            }
            (_, Value::Null) => {
                return Ok(match binary.op.as_str() {
                    "==" => false,
                    "!=" => true,
                    _ => false,
                });
            }
            _ => {}
        }

        let left_num = left.as_f64().ok_or_else(|| {
            anyhow!(
                "Left value must be a number or numeric string, got {:?}",
                left
            )
        })?;

        let right_num = right_value
            .as_f64()
            .ok_or_else(|| anyhow!("Right value must be a number, got {:?}", right_value))?;

        let right_modified = if let Some(modifier) = &binary.modifier {
            let modifier_value = match &modifier.value {
                ModifierValue::Number(num) => *num,
                ModifierValue::Variable(var) => {
                    let var_name = var.strip_prefix('$').ok_or_else(|| {
                        anyhow!("Variable reference must start with '$': {}", var)
                    })?;
                    let val = self.get_var(var_name)?;
                    val.as_f64().ok_or_else(|| {
                        anyhow!(
                            "Modifier variable '{}' must be a number, got {:?}",
                            var_name,
                            val
                        )
                    })?
                }
            };
            match modifier.op.as_str() {
                "*" => right_num * modifier_value,
                "/" => right_num / modifier_value,
                "+" => right_num + modifier_value,
                "-" => right_num - modifier_value,
                _ => {
                    return Err(anyhow!(
                        "Unknown condition modifier operator '{}'",
                        modifier.op
                    ));
                }
            }
        } else {
            right_num
        };

        match binary.op.as_str() {
            "==" => Ok(left_num == right_modified),
            "!=" => Ok(left_num != right_modified),
            ">" => Ok(left_num > right_modified),
            "<" => Ok(left_num < right_modified),
            ">=" => Ok(left_num >= right_modified),
            "<=" => Ok(left_num <= right_modified),
            _ => Err(anyhow!("Unknown logical operator '{}'", binary.op)),
        }
    }

    fn resolve_number(&self, var_name: &str) -> Result<f64> {
        let value = self.get_var(var_name)?;

        if let Some(num) = value.as_f64() {
            return Ok(num);
        }

        if let Some(str_val) = value.as_str() {
            return str_val.parse::<f64>().map_err(|_| {
                anyhow!(
                    "Variable '{}' has string '{}' but cannot be parsed as number",
                    var_name,
                    str_val
                )
            });
        }

        Err(anyhow!(
            "Variable '{}' must be a number or numeric string, got {:?}",
            var_name,
            value
        ))
    }

    fn get_var(&self, name: &str) -> Result<&Value> {
        self.vars
            .get(name)
            .ok_or_else(|| anyhow!("Variable '{}' not found", name))
    }

    fn expand_args(&self, args: &[String]) -> Result<Vec<String>> {
        let mut expanded = Vec::new();

        for arg in args {
            if let Some(var_name) = arg.strip_prefix('$') {
                let val = self.get_var(var_name)?;
                log::debug!("  Expanding variable '{}' = {}", var_name, val);

                let extracted_str = match val {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => n.to_string(),
                    Value::Bool(b) => b.to_string(),
                    _ => val.to_string(),
                };
                expanded.push(extracted_str);
            } else {
                expanded.push(arg.clone());
            }
        }

        Ok(expanded)
    }

    pub fn vars_mut(&mut self) -> &mut HashMap<String, Value> {
        &mut self.vars
    }
}

impl Default for Executor {
    fn default() -> Self {
        Self::new()
    }
}
