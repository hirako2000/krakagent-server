use super::models::*;
use anyhow::{Result, anyhow};
use chrono::{Duration, Utc};
use regex::Regex;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::process::Command;
use std::sync::Arc;
use tokio::sync::broadcast;

lazy_static::lazy_static! {
    static ref INTERVAL_PATTERN: Regex = Regex::new(r"^(\d+)([hmd]?)$").unwrap();
    static ref SINCE_PATTERN: Regex = Regex::new(r"^-(\d+)([hmd])$").unwrap();
}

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
                        "step": step
                    }));
                    if executed {
                        log::info!("✅ Step executed successfully");
                    } else {
                        log::info!("⏭️ Step skipped");
                    }
                }
                Ok(None) => {
                    // Should not happen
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

    fn get_step_description(&self, step: &Step) -> String {
        match step {
            Step::Command(cmd) => cmd
                .description
                .clone()
                .unwrap_or_else(|| format!("Execute command: {:?}", cmd.command)),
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
                format!("Filter array from '{}' where {} {} {:?}", op.source, op.condition.field, op.condition.op, op.condition.value)
            }),
        }
    }

    fn get_step_type(&self, step: &Step) -> String {
        match step {
            Step::Command(_) => "command".to_string(),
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
                Ok(Some(executed))  // Some(true) = executed, Some(false) = skipped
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
                let parsed = Self::parse_interval_to_minutes(interval_value)?;
                processed.push(arg.clone());
                processed.push(parsed.to_string());
                i += 2;
                continue;
            }

            if arg == "--since" && i + 1 < args.len() {
                let since_value = &args[i + 1];
                let parsed = Self::parse_since_to_timestamp(since_value)?;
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

    fn parse_interval_to_minutes(interval: &str) -> Result<u64> {
        let captures = INTERVAL_PATTERN.captures(interval).ok_or_else(|| {
            anyhow!(
                "Invalid interval format: '{}'. Expected e.g., '60', '1h', '1d'",
                interval
            )
        })?;

        let value: u64 = captures[1].parse()?;
        let unit = captures.get(2).map(|m| m.as_str()).unwrap_or("");

        match unit {
            "" | "m" => Ok(value),
            "h" => Ok(value * 60),
            "d" => Ok(value * 1440),
            _ => Err(anyhow!("Unknown interval unit: '{}'", unit)),
        }
    }

    fn parse_since_to_timestamp(since: &str) -> Result<i64> {
        let captures = SINCE_PATTERN.captures(since).ok_or_else(|| {
            anyhow!(
                "Invalid since format: '{}'. Expected e.g., '-50d', '-1h', '-30m'",
                since
            )
        })?;

        let value: i64 = captures[1].parse()?;
        let unit = &captures[2];

        let now = Utc::now();
        let duration = match unit {
            "m" => Duration::minutes(value),
            "h" => Duration::hours(value),
            "d" => Duration::days(value),
            _ => return Err(anyhow!("Unknown since unit: '{}'", unit)),
        };

        Ok((now - duration).timestamp())
    }

    fn normalize_response(&self, output: Value, command: &[String]) -> Value {
        if command.len() < 2 {
            return output;
        }

        match command[1].as_str() {
            "ticker" => {
                if command.len() >= 3 {
                    self.normalize_ticker_response(output, &command[2])
                } else {
                    output
                }
            }
            "ohlc" => {
                if command.len() >= 3 {
                    let pair = &command[2];
                    let interval = self.extract_interval_from_command(command).unwrap_or(60);
                    self.normalize_ohlc_response(output, pair, interval)
                } else {
                    output
                }
            }
            _ => output,
        }
    }

    fn normalize_ticker_response(&self, raw: Value, requested_pair: &str) -> Value {
        let pair_key = match raw.as_object().and_then(|obj| obj.keys().next()) {
            Some(key) => key,
            None => return raw,
        };

        let ticker_data = match raw.get(pair_key) {
            Some(data) => data,
            None => return raw,
        };

        let price = ticker_data
            .get("c")
            .and_then(|c| c.as_array())
            .and_then(|arr| arr.first())
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<f64>().ok());

        let volume = ticker_data
            .get("c")
            .and_then(|c| c.as_array())
            .and_then(|arr| arr.get(1))
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<f64>().ok());

        json!({
            "pair": requested_pair,
            "price": price,
            "volume": volume,
        })
    }

    fn normalize_ohlc_response(
        &self,
        raw: Value,
        requested_pair: &str,
        interval_minutes: u64,
    ) -> Value {
        let pair_key = match raw.as_object().and_then(|obj| obj.keys().next()) {
            Some(key) => key,
            None => return raw,
        };

        let candles_array = match raw.get(pair_key).and_then(|v| v.as_array()) {
            Some(arr) => arr,
            None => return raw,
        };

        if candles_array.is_empty() {
            return json!({
                "pair": requested_pair,
                "interval": interval_minutes,
                "candles": {
                    "current": null,
                    "previous": null,
                    "all": []
                }
            });
        }

        let mut normalized_candles = Vec::new();

        for candle in candles_array {
            if let Value::Array(values) = candle {
                if values.len() >= 8 {
                    let candle_obj = json!({
                        "timestamp": values[0].as_i64().or_else(|| values[0].as_str().and_then(|s| s.parse().ok())),
                        "open": values[1].as_str().and_then(|s| s.parse::<f64>().ok()),
                        "high": values[2].as_str().and_then(|s| s.parse::<f64>().ok()),
                        "low": values[3].as_str().and_then(|s| s.parse::<f64>().ok()),
                        "close": values[4].as_str().and_then(|s| s.parse::<f64>().ok()),
                        "vwap": values[5].as_str().and_then(|s| s.parse::<f64>().ok()),
                        "volume": values[6].as_str().and_then(|s| s.parse::<f64>().ok()),
                        "trades": values[7].as_i64().or_else(|| values[7].as_str().and_then(|s| s.parse().ok())),
                    });
                    normalized_candles.push(candle_obj);
                }
            }
        }

        normalized_candles.reverse();

        let current = normalized_candles.first().cloned();
        let previous = normalized_candles.get(1).cloned();

        json!({
            "pair": requested_pair,
            "interval": interval_minutes,
            "candles": {
                "current": current,
                "previous": previous,
                "all": normalized_candles
            }
        })
    }

    fn extract_interval_from_command(&self, command: &[String]) -> Option<u64> {
        for i in 0..command.len().saturating_sub(1) {
            if command[i] == "--interval" {
                if let Ok(parsed) = Self::parse_interval_to_minutes(&command[i + 1]) {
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
        log::info!(
            "🔍 Extracting field from '{}' with path: {:?}",
            op.source,
            op.path
        );

        let source = self.get_var(&op.source)?;
        let mut current = source;

        for key in &op.path {
            current = current
                .get(key)
                .ok_or_else(|| anyhow!("Path segment '{}' not found in '{}'", key, op.source))?;
        }

        log::info!("✅ Extracted value: {}", current);
        log::info!("📤 Saved as: '{}'", op.save_as);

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

        let array = if let Some(candles) = source.get("candles") {
            candles
                .get("all")
                .and_then(|v| v.as_array())
                .ok_or_else(|| anyhow!("Source '{}' has no 'candles.all' array", op.source))?
        } else {
            source
                .as_array()
                .ok_or_else(|| anyhow!("Source '{}' is not an array", op.source))?
        };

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
                let var_name = var.strip_prefix('$').ok_or_else(|| {
                    anyhow!("Variable reference must start with '$': {}", var)
                })?;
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
        log::info!("🔍 Filtering array from '{}' with condition {:?}", op.source, op.condition);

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
            FilterValue::Number(n) => {
                Value::Number(serde_json::Number::from_f64(*n).unwrap_or(serde_json::Number::from(0)))
            }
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
                    ">" => {
                        match (field_value.as_f64(), filter_value.as_f64()) {
                            (Some(a), Some(b)) => a > b,
                            _ => false,
                        }
                    }
                    "<" => {
                        match (field_value.as_f64(), filter_value.as_f64()) {
                            (Some(a), Some(b)) => a < b,
                            _ => false,
                        }
                    }
                    ">=" => {
                        match (field_value.as_f64(), filter_value.as_f64()) {
                            (Some(a), Some(b)) => a >= b,
                            _ => false,
                        }
                    }
                    "<=" => {
                        match (field_value.as_f64(), filter_value.as_f64()) {
                            (Some(a), Some(b)) => a <= b,
                            _ => false,
                        }
                    }
                    _ => false,
                }
            })
            .cloned()
            .collect();

        log::info!("✅ Filtered {} items to {} items", array.len(), filtered.len());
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
            Condition::Variable(var) => {
                let value = self.get_var(var)?;
                value.as_bool().ok_or_else(|| anyhow!("Variable '{}' is not a boolean", var))
            }
        }
    }

    fn evaluate_binary(&mut self, binary: &BinaryCondition) -> Result<bool> {
        let left = self.get_var(&binary.left)?;
        let right_value = match &binary.right {
            RightValue::Variable(var) => {
                let var_name = var.strip_prefix('$').ok_or_else(|| {
                    anyhow!("Variable references in conditions must use '$' prefix: {}", var)
                })?;
                self.get_var(var_name)?
            }
            RightValue::Number(num) => &Value::Number(serde_json::Number::from_f64(*num).unwrap_or(serde_json::Number::from(0))),
        };

        // Handle null comparisons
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

        // Convert to numbers for comparison
        let left_num = left.as_f64().ok_or_else(|| {
            anyhow!("Left value must be a number or numeric string, got {:?}", left)
        })?;

        let right_num = right_value.as_f64().ok_or_else(|| {
            anyhow!("Right value must be a number, got {:?}", right_value)
        })?;

        // Apply modifier if present
        let right_modified = if let Some(modifier) = &binary.modifier {
            let modifier_value = match &modifier.value {
                ModifierValue::Number(num) => *num,
                ModifierValue::Variable(var) => {
                    let var_name = var.strip_prefix('$').ok_or_else(|| {
                        anyhow!("Variable reference must start with '$': {}", var)
                    })?;
                    let val = self.get_var(var_name)?;
                    val.as_f64().ok_or_else(|| {
                        anyhow!("Modifier variable '{}' must be a number, got {:?}", var_name, val)
                    })?
                }
            };
            match modifier.op.as_str() {
                "*" => right_num * modifier_value,
                "/" => right_num / modifier_value,
                "+" => right_num + modifier_value,
                "-" => right_num - modifier_value,
                _ => return Err(anyhow!("Unknown condition modifier operator '{}'", modifier.op)),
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